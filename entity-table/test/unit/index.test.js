"use strict";

const { expect } = require("chai");
const sinon = require("sinon");
const stream = require("stream");
const crypto = require("crypto");
const leo = require("leo-sdk");
const connector = require("../../index.js");

const ls = leo.streams;
const TABLE = "test-entity";
const FAST_RETRY = { initialDelay: 1, maxDelay: 2, failAfter: 5 };

function throttle() {
	// the shape AWS SDK v3 throws for a throttled BatchWriteItem: no `retryable`, `$retryable` undefined
	const err = new Error("The level of configured provisioned throughput for the table was exceeded.");
	err.name = "ProvisionedThroughputExceededException";
	err.$fault = "client";
	err.$retryable = undefined;
	err.$metadata = { httpStatusCode: 400, attempts: 3 };
	return err;
}

function validationError() {
	const err = new Error("Item size has exceeded the maximum allowed size");
	err.name = "ValidationException";
	err.$fault = "client";
	err.$metadata = { httpStatusCode: 400 };
	return err;
}

function record(id, extra = {}) {
	return Object.assign({ id: String(id), partition: `test-${id % 10}` }, extra);
}

// text that does not compress, so a record of it stays large after deflate
function noise(bytes) {
	return crypto.randomBytes(Math.ceil(bytes * 3 / 4)).toString("base64").slice(0, bytes);
}

function writtenItems(batchWriteStub, call) {
	return batchWriteStub.getCall(call).args[0].RequestItems[TABLE].map(r => r.PutRequest.Item);
}

function load(records, opts = {}) {
	return new Promise((resolve, reject) => {
		ls.pipe(
			stream.Readable.from(records),
			connector.load(TABLE, "test", (r) => r, Object.assign({ records: 100, retry: FAST_RETRY }, opts)),
			(err) => err ? reject(err) : resolve()
		);
	});
}

describe("leo-connector-entity-table", function() {
	let sandbox;
	let batchWrite;

	beforeEach(function() {
		sandbox = sinon.createSandbox();
		batchWrite = sandbox.stub(leo.aws.dynamodb.docClient, "batchWrite");
	});

	afterEach(function() {
		sandbox.restore();
		if (this.restoreS3) {
			this.restoreS3();
			this.restoreS3 = null;
		}
	});

	describe("isRetryableError", function() {
		it("retries SDK v3 throttles, which carry no `retryable` field", function() {
			expect(connector.isRetryableError(throttle())).to.equal(true);
			for (const name of ["ThrottlingException", "RequestLimitExceeded", "InternalServerError"]) {
				expect(connector.isRetryableError({ name, $metadata: { httpStatusCode: 400 } }), name).to.equal(true);
			}
		});

		it("retries 429, 5xx, SDK v2 retryable errors and dropped connections", function() {
			expect(connector.isRetryableError({ name: "Whatever", $metadata: { httpStatusCode: 429 } })).to.equal(true);
			expect(connector.isRetryableError({ name: "Whatever", $metadata: { httpStatusCode: 503 } })).to.equal(true);
			expect(connector.isRetryableError({ name: "Whatever", retryable: true })).to.equal(true);
			expect(connector.isRetryableError({ name: "Error", code: "ECONNRESET" })).to.equal(true);
		});

		it("does not retry errors a retry cannot fix", function() {
			expect(connector.isRetryableError(validationError())).to.equal(false);
			expect(connector.isRetryableError({ name: "ConditionalCheckFailedException", $metadata: { httpStatusCode: 400 } })).to.equal(false);
			expect(connector.isRetryableError(null)).to.equal(false);
			expect(connector.isRetryableError("error")).to.equal(false);
		});
	});

	describe("load (writing to DynamoDB)", function() {
		it("backs off on a throttle and writes the batch once capacity returns", async function() {
			batchWrite.onCall(0).rejects(throttle());
			batchWrite.onCall(1).rejects(throttle());
			batchWrite.resolves({ UnprocessedItems: {} });

			await load([record(1), record(2), record(3)]);

			expect(batchWrite.callCount).to.equal(3);
			expect(writtenItems(batchWrite, 2).map(r => r.id)).to.deep.equal(["1", "2", "3"]);
		});

		it("fails at once on an error a retry cannot fix", async function() {
			batchWrite.rejects(validationError());

			const err = await load([record(1)]).then(() => null, e => e);

			expect(err).to.have.property("name", "ValidationException");
			expect(batchWrite.callCount).to.equal(1);
		});

		it("gives up after the retry budget", async function() {
			batchWrite.rejects(throttle());

			const err = await load([record(1)]).then(() => null, e => e);

			expect(err).to.have.property("name", "ProvisionedThroughputExceededException");
			expect(batchWrite.callCount).to.equal(FAST_RETRY.failAfter);
		});

		it("retries only the records DynamoDB left unprocessed", async function() {
			batchWrite.onCall(0).callsFake(async (params) => ({
				UnprocessedItems: { [TABLE]: params.RequestItems[TABLE].filter(r => r.PutRequest.Item.id === "2") }
			}));
			batchWrite.resolves({ UnprocessedItems: {} });

			await load([record(1), record(2), record(3)]);

			expect(batchWrite.callCount).to.equal(2);
			expect(writtenItems(batchWrite, 1).map(r => r.id)).to.deep.equal(["2"]);
		});

		it("stores records exactly as before when merge is off: small as-is, large compressed", async function() {
			batchWrite.resolves({ UnprocessedItems: {} });
			const small = record(1, { name: "small" });
			const large = record(2, { blob: "x".repeat(6000) });

			await load([small, large], { merge: false });

			const [storedSmall, storedLarge] = writtenItems(batchWrite, 0);
			expect(storedSmall).to.deep.equal(small);
			expect(storedLarge).to.deep.equal({
				id: "2",
				partition: "test-2",
				compressedData: connector.deflate(JSON.stringify(large))
			});
		});

		it("moves a record that is still too large after compression to S3, once, even across retries", async function() {
			const s3Before = leo.configuration.s3;
			leo.configuration.s3 = "test-bucket";
			this.restoreS3 = () => { leo.configuration.s3 = s3Before; };
			const uploads = [];
			sandbox.stub(ls, "toS3").callsFake((bucket, key) => {
				let body = "";
				return new stream.Writable({
					write(chunk, _enc, cb) {
						body += chunk;
						cb();
					},
					final(cb) {
						uploads.push({ bucket, key, body });
						cb();
					}
				});
			});
			batchWrite.onCall(0).rejects(throttle());
			batchWrite.resolves({ UnprocessedItems: {} });
			const huge = record(3, { blob: noise(700000) });

			await load([huge]);

			expect(uploads).to.have.length(1);
			expect(uploads[0].bucket).to.equal("test-bucket");
			expect(JSON.parse(uploads[0].body)).to.deep.equal(huge);
			const first = writtenItems(batchWrite, 0)[0];
			const second = writtenItems(batchWrite, 1)[0];
			expect(second).to.deep.equal({ id: "3", partition: "test-3", _s3: { bucket: "test-bucket", key: uploads[0].key } });
			expect(first._s3.key).to.equal(second._s3.key);
		});

		it("applies a merge function to records of one key in a batch before compressing them", async function() {
			batchWrite.resolves({ UnprocessedItems: {} });
			const batchGetTable = sandbox.stub(leo.aws.dynamodb, "batchGetTable");
			const mergeFn = sinon.spy((existing, incoming) => {
				incoming.change_reasons = existing.change_reasons.concat(incoming.change_reasons);
				return incoming;
			});
			const blob = "y".repeat(6000);

			await load([
				record(7, { change_reasons: ["ship"], blob }),
				record(7, { change_reasons: ["cancel"], blob })
			], { merge: mergeFn, mergeDb: false });

			expect(batchGetTable.called).to.equal(false);
			expect(mergeFn.calledOnce).to.equal(true);
			const stored = writtenItems(batchWrite, 0);
			expect(stored).to.have.length(1);
			expect(JSON.parse(connector.inflate(stored[0].compressedData)).change_reasons).to.deep.equal(["ship", "cancel"]);
		});

		it("with mergeDb, merges the stored record (decoded) into the new one", async function() {
			batchWrite.resolves({ UnprocessedItems: {} });
			const storedBefore = record(8, { change_reasons: ["create"], blob: "z".repeat(6000) });
			sandbox.stub(leo.aws.dynamodb, "batchGetTable").callsFake((table, keys, opts, done) => {
				expect(keys).to.deep.equal([{ partition: "test-8", id: "8" }]);
				done(null, [{ id: "8", partition: "test-8", compressedData: connector.deflate(JSON.stringify(storedBefore)) }]);
			});
			const mergeFn = (existing, incoming) => Object.assign({}, existing, incoming, {
				change_reasons: existing.change_reasons.concat(incoming.change_reasons)
			});

			await load([record(8, { change_reasons: ["ship"] })], { merge: mergeFn });

			const stored = writtenItems(batchWrite, 0)[0];
			const whole = JSON.parse(connector.inflate(stored.compressedData));
			expect(whole.change_reasons).to.deep.equal(["create", "ship"]);
			expect(whole.blob).to.equal(storedBefore.blob);
		});

		it("with mergeDb, a retried batch merges the stored record in once, even when the merge edits its input", async function() {
			batchWrite.onCall(0).rejects(throttle());
			batchWrite.resolves({ UnprocessedItems: {} });
			sandbox.stub(leo.aws.dynamodb, "batchGetTable").callsFake((table, keys, opts, done) => {
				done(null, [record(9, { change_reasons: ["create"] })]);
			});
			// edits and returns the incoming record, as order's merge does
			const mergeFn = (existing, incoming) => {
				incoming.change_reasons = existing.change_reasons.concat(incoming.change_reasons);
				return incoming;
			};

			await load([record(9, { change_reasons: ["ship"] })], { merge: mergeFn });

			expect(batchWrite.callCount).to.equal(2);
			expect(writtenItems(batchWrite, 1)[0].change_reasons).to.deep.equal(["create", "ship"]);
		});

		it("reports an error thrown by the transform instead of crashing", async function() {
			const err = await new Promise((resolve) => {
				ls.pipe(
					stream.Readable.from([record(1)]),
					connector.load(TABLE, "test", () => { throw new Error("bad payload"); }, { retry: FAST_RETRY }),
					resolve
				);
			});

			expect(err).to.have.property("message", "bad payload");
			expect(batchWrite.called).to.equal(false);
		});
	});

	describe("loadFromQueue (checkpoints)", function() {
		let checkpoint;

		function events(n) {
			return Array.from({ length: n }, (_, i) => ({
				eid: `z/2026/12/22/16/20/${1000 + i}-0000000`,
				event: "test-queue",
				event_source_timestamp: 1797960000000 + i,
				payload: record(i + 1)
			}));
		}

		function run(evts, opts = {}) {
			sandbox.stub(leo, "read").returns(stream.Readable.from(evts));
			return connector.loadFromQueue(TABLE, "test-queue", (r) => r, Object.assign({
				botId: "test-bot",
				records: 2,
				retry: FAST_RETRY,
				system: "system:test-entity"
			}, opts));
		}

		beforeEach(function() {
			checkpoint = sandbox.stub(leo.bot, "checkpoint").callsFake((id, queue, data, done) => done());
		});

		it("checkpoints the last event read when the run succeeds (unchanged)", async function() {
			batchWrite.resolves({ UnprocessedItems: {} });
			const evts = events(5);

			await run(evts);

			const reads = checkpoint.getCalls().filter(c => c.args[1] === "test-queue");
			expect(reads).to.have.length(1);
			expect(reads[0].args[2]).to.include({ eid: evts[4].eid, units: 5 });
		});

		it("checkpoints only the events whose batch was written when a later batch fails", async function() {
			batchWrite.onCall(0).resolves({ UnprocessedItems: {} });
			batchWrite.onCall(1).rejects(validationError());
			const evts = events(5);

			const err = await run(evts).then(() => null, e => e);

			expect(err).to.have.property("name", "ValidationException");
			expect(checkpoint.callCount).to.equal(1);
			expect(checkpoint.getCall(0).args[0]).to.equal("test-bot");
			expect(checkpoint.getCall(0).args[1]).to.equal("test-queue");
			expect(checkpoint.getCall(0).args[2]).to.include({ eid: evts[1].eid, units: 2 });
		});

		it("checkpoints nothing when no batch was written", async function() {
			batchWrite.rejects(validationError());

			const err = await run(events(3)).then(() => null, e => e);

			expect(err).to.have.property("name", "ValidationException");
			expect(checkpoint.called).to.equal(false);
		});

		it("does not checkpoint past the last written event, even over events the filter skipped", async function() {
			batchWrite.onCall(0).resolves({ UnprocessedItems: {} });
			batchWrite.onCall(1).rejects(validationError());
			const evts = events(6);
			// events 3 and 4 are skipped; 5 and 6 form the batch that fails
			const skip = new Set([evts[2].eid, evts[3].eid]);

			await run(evts, { filter: (e) => !skip.has(e.eid) }).then(() => null, e => e);

			expect(checkpoint.callCount).to.equal(1);
			expect(checkpoint.getCall(0).args[2]).to.include({ eid: evts[1].eid, units: 2 });
		});

		describe("inside a Lambda", function() {
			let registryBefore;
			let msLeft;

			beforeEach(function() {
				registryBefore = leo.configuration.registry;
				msLeft = 60000;
				// where the leo cron wrapper puts the Lambda context
				leo.configuration.registry = { context: { getRemainingTimeInMillis: () => msLeft } };
			});

			afterEach(function() {
				leo.configuration.registry = registryBefore;
			});

			it("stops retrying when the Lambda is about to time out, and checkpoints what was written", async function() {
				batchWrite.onCall(0).resolves({ UnprocessedItems: {} });
				batchWrite.callsFake(async () => {
					// the second batch is throttled, and by now the Lambda has 5 s left: less than the 10 s margin
					msLeft = 5000;
					throw throttle();
				});
				const evts = events(4);

				const err = await run(evts).then(() => null, e => e);

				expect(err).to.have.property("name", "ProvisionedThroughputExceededException");
				// no retry was started (the budget alone would allow FAST_RETRY.failAfter attempts)
				expect(batchWrite.callCount).to.equal(2);
				expect(checkpoint.callCount).to.equal(1);
				expect(checkpoint.getCall(0).args[2]).to.include({ eid: evts[1].eid, units: 2 });
			});

			it("does not start a batch it has no time to write", async function() {
				batchWrite.onCall(0).callsFake(async () => {
					msLeft = 5000;
					return { UnprocessedItems: {} };
				});
				batchWrite.resolves({ UnprocessedItems: {} });
				const evts = events(4);

				const err = await run(evts).then(() => null, e => e);

				expect(err).to.be.an("error");
				expect(err.message).to.match(/Not enough time left/);
				expect(batchWrite.callCount).to.equal(1);
				expect(checkpoint.getCall(0).args[2]).to.include({ eid: evts[1].eid, units: 2 });
			});

			it("retries as usual while there is time", async function() {
				batchWrite.onCall(1).rejects(throttle());
				batchWrite.resolves({ UnprocessedItems: {} });
				const evts = events(4);

				await run(evts);

				expect(batchWrite.callCount).to.equal(3);
				const reads = checkpoint.getCalls().filter(c => c.args[1] === "test-queue");
				expect(reads[0].args[2]).to.include({ eid: evts[3].eid, units: 4 });
			});
		});

		it("rides out a throttle without failing the run", async function() {
			batchWrite.onCall(1).rejects(throttle());
			batchWrite.resolves({ UnprocessedItems: {} });
			const evts = events(4);

			await run(evts);

			const reads = checkpoint.getCalls().filter(c => c.args[1] === "test-queue");
			expect(reads).to.have.length(1);
			expect(reads[0].args[2]).to.include({ eid: evts[3].eid, units: 4 });
		});
	});

	it("advertises what it supports", function() {
		expect(connector.capabilities).to.include({ mergeFunction: true, mergeDb: true });
	});
});
