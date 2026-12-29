/* global structuredClone */
const leoaws = require('leo-aws');
let leo = require("leo-sdk");
const { ParserName } = require("leo-sdk/lib/stream/helper/parser-util");
const logger = require('leo-logger')('leo-connector-entity-table');
let ls = leo.streams;
let refUtil = require("leo-sdk/lib/reference.js");
let merge = require("lodash.merge");
var backoff = require("backoff");
var async = require("async");
const { unmarshall } = require("@aws-sdk/util-dynamodb");
const zlib = require('zlib');
const uuid = require('uuid');
const stream = require("stream");

const GZIP_MIN = 5000;
const DYNAMODB_MAX_SIZE = 400000;

// Where a record came from on the source queue, so loadFromQueue can checkpoint only what was written.
// A symbol key never reaches JSON.stringify or the DynamoDB marshaller.
const SOURCE_POSITION = Symbol("leo-connector-entity-table.sourcePosition");

// Retry budget for one buffered batch: fibonacci backoff from initialDelay up to maxDelay, giving up after
// failAfter attempts (the first attempt counts). The defaults retry for about a minute. A wait never starts
// unless the Lambda has that wait plus timeMargin left, so a retry cannot run into the Lambda's timeout.
const DEFAULT_RETRY = {
	initialDelay: 100,
	maxDelay: 5000,
	failAfter: 20,
	timeMargin: 10000
};

// Milliseconds left in this Lambda invocation, or Infinity outside one. The leo cron wrapper puts the Lambda
// context in the registry.
function remainingTime() {
	const registry = leo.configuration && leo.configuration.registry;
	const context = registry && registry.context;
	return context && typeof context.getRemainingTimeInMillis === "function" ? context.getRemainingTimeInMillis() : Infinity;
}

// AWS SDK v2 marked retryable errors with `err.retryable`. SDK v3 does not set that field, so errors are also
// classified by name and HTTP status, the way the SDK's own retry strategy does.
const RETRYABLE_ERROR_NAMES = new Set([
	"ProvisionedThroughputExceededException",
	"ThrottlingException",
	"Throttling",
	"RequestLimitExceeded",
	"TooManyRequestsException",
	"InternalServerError",
	"InternalFailure",
	"ServiceUnavailable",
	"RequestTimeout",
	"RequestTimeoutException",
	"TimeoutError",
	"ECONNRESET",
	"ETIMEDOUT",
	"EPIPE",
	"EAI_AGAIN"
]);

function isRetryableError(err) {
	if (!err || typeof err !== "object") {
		return false;
	}
	if (err.retryable === true || err.$retryable) {
		return true;
	}
	if (RETRYABLE_ERROR_NAMES.has(err.name) || RETRYABLE_ERROR_NAMES.has(err.code)) {
		return true;
	}
	const status = (err.$metadata && err.$metadata.httpStatusCode) || err.statusCode;
	return status === 429 || (typeof status === "number" && status >= 500);
}

function deflate(string) {
	return zlib.deflateSync(string).toString('base64');
}

function inflate(string) {
	return zlib.inflateSync(Buffer.from(string, 'base64')).toString();
}

function carrySourcePosition(target, from) {
	if (target && typeof target === "object" && from && from[SOURCE_POSITION] && target[SOURCE_POSITION] !== from[SOURCE_POSITION]) {
		Object.defineProperty(target, SOURCE_POSITION, {
			value: from[SOURCE_POSITION],
			configurable: true,
			enumerable: false,
			writable: true
		});
	}
	return target;
}

function hashCode(str) {
	if (typeof str === "number") {
		return str;
	} else if (Array.isArray(str)) {
		let h = 0;
		for (let a = 0; a < str.length; a++) {
			h += hashCode(str[a]);
		}
		return h;
	}
	let hash = 0,
		i, chr;
	if (str.length === 0) return hash;
	for (i = 0; i < str.length; i++) {
		chr = str.charCodeAt(i);
		hash = ((hash << 5) - hash) + chr;
		hash |= 0; // Convert to 32bit integer
	}
	return hash;
}

async function fetchFromS3(image) {
	return await new Promise((resolve, reject) => {
		let data = '';
		logger.info(`Fetching image from S3: ${JSON.stringify(image._s3)}`);
		// this is only here to get some bad data through from the first version
		if (image._s3.file) {
			image._s3.key = image._s3.file;
			delete image._s3.file;
		}
		ls.pipe(
			ls.fromS3(image._s3),
			new stream.Writable({
				write(chunk, _encoding, callback) {
					data += chunk;
					callback();
				}
			}),
			(err) => {
				if (err) {
					return reject(err);
				}
				try {
					const json = JSON.parse(data);
					resolve(json);
				} catch (e) {
					reject(e);
				}
			}
		);
	});
}

async function drain(stream) {
	return new Promise((resolve) => {
		stream.once("drain", () => resolve());
	});
}

module.exports = {
	/**
	 * Expects a string, deflates it, and converts it to base64
	 * @param string
	 * @returns {string}
	 */
	deflate: deflate,
	/**
	 * What this version supports, so a caller can refuse to run on an older connector.
	 */
	capabilities: Object.freeze({
		mergeFunction: true,
		mergeDb: true,
		retriesThrottles: true,
		checkpointsOnFailure: true
	}),
	isRetryableError: isRetryableError,
	hash: (entity, id, count = 10) => {
		let hash = Math.abs(hashCode(id)) % count;
		return `${entity}-${hash}`;
	},
	/**
	 * Expects a base64 encoded string, decodes it, and inflates it.
	 * @param string
	 * @returns {string}
	 */
	inflate: inflate,
	get: function(table, entity, id) {
		if (id === undefined) {
			id = entity;
			entity = "";
		} else {
			entity += "-";
		}

		return leoaws.dynamodb.query({
			TableName: table,
			KeyConditionExpression: `#partition = :partition and #id = :id`,
			ExpressionAttributeNames: {
				"#partition": "partition",
				"#id": "id"
			},
			ExpressionAttributeValues: {
				":partition": entity + (hashCode(id) % 10),
				":id": id
			},
			Limit: 1
		}).then(data => (data.Items[0] && data.Items[0].data));
	},
	load: function(table, entity, objFunc, opts = {}) {
		opts = Object.assign({
			records: 25,
			range: 'id',
			hash: 'partition',
			merge: false
		}, opts || {});

		let self = this;
		return ls.pipeline(
			ls.through(async function(obj, done) {
				let e;
				try {
					e = await objFunc(obj, self.hash);
				} catch (err) {
					return done(err);
				}
				if (e === undefined) {
					return done();
				}
				if (!e[opts.range]) {
					return done(new Error(`${opts.range} is required`));
				} else if (!e[opts.hash]) {
					return done(new Error(`${opts.hash} is required`));
				}
				// Compression and the S3 overflow happen when the batch is written (see storedForm), after any
				// merge, so a merge function always sees whole records.
				done(null, carrySourcePosition(e, obj));
			}),
			toDynamoDB(table, opts)
		);
	},
	loadFromQueue: function(table, queue, objFunc, opts) {
		opts = Object.assign({
			records: 25
		}, opts || {});

		return new Promise((resolve, reject) => {
			let entity = refUtil.ref(queue).id;
			let botId = opts.botId || `${entity}_entity_loader`;
			let stats = ls.stats(botId, queue);
			let readOpts = {};
			if (opts.limit) {
				readOpts.limit = opts.limit;
			}
			if (opts.start) {
				readOpts.start = opts.start;
			}
			if (opts.fast_s3_read) {
				readOpts.fast_s3_read = opts.fast_s3_read;
			}
			if (opts.fast_s3_read_parallel_fetch_max_bytes) {
				readOpts.fast_s3_read_parallel_fetch_max_bytes = opts.fast_s3_read_parallel_fetch_max_bytes;
			}
			if (opts.stream_query_limit) {
				readOpts.stream_query_limit = opts.stream_query_limit;
			}
			if (opts.loops) {
				readOpts.loops = opts.loops;
			}
			if (opts.autoConfigure) {
				readOpts.autoConfigure = opts.autoConfigure;
			}
			if (opts.parser) {
				readOpts.parser = opts.parser;
			}
			if (opts.parserOpts) {
				readOpts.parserOpts = opts.parserOpts;
			}
			// eslint-disable-next-line no-unused-vars
			const filter = opts.filter ? opts.filter : function (_obj) { return true; };
			let recordsProcessed = 0;

			// The last source event whose batch was fully written. Events reach the writer in read order and
			// its batches are written one at a time, so every event up to this one is in DynamoDB (or was
			// skipped by filter or objFunc). If the run fails, checkpointing it keeps that progress.
			let unitsRead = 0;
			let committed = null;
			const loadOpts = Object.assign({}, opts, {
				onCommit: (position) => {
					committed = position;
					if (typeof opts.onCommit === "function") {
						opts.onCommit(position);
					}
				}
			});
			const checkpointCommitted = (done) => {
				if (!committed || !(committed.units > 0)) {
					return done();
				}
				logger.info(`Run failed; checkpointing ${committed.eid}, the last event written (${committed.units} of ${stats.get().units} read)`);
				stats.checkpoint({
					eid: committed.eid,
					units: committed.units,
					ended_timestamp: committed.readAt
				}, (err) => {
					if (err) {
						logger.error("Could not checkpoint the events written before the failure", err);
					}
					done();
				});
			};

			ls.pipe(
				leo.read(botId, queue, readOpts),
				stats,
				ls.through((event, done) => {
					unitsRead += event.units || 1;
					event[SOURCE_POSITION] = {
						eid: event.eid,
						units: unitsRead,
						readAt: Date.now()
					};
					done(null, event);
				}),
				leo.streams.through((event, done) => {
					try {
						const result = filter(event);
						if (result) {
							recordsProcessed++;
							if (readOpts.parser == ParserName.FastJson && event.__unparsed_value__) {
								event.payload = JSON.parse(event.__unparsed_value__).payload;
								delete event.__unparsed_value__;
							}
							done(null, event);
						} else {
							done();
						}
					} catch (e) {
						done(e);
					}
				}),	
				ls.through((event, done) => {
					const payload = event.payload;
					if (payload && typeof payload === "object" && Object.isExtensible(payload)) {
						carrySourcePosition(payload, event);
					}
					done(null, payload);
				}),
				this.load(table, entity, objFunc, loadOpts),
				(err) => {
					if (err) {
						console.log("Error:", err);
						return checkpointCommitted(() => reject(err));
					}
					let statsData = stats.get();
					stats.checkpoint((err) => {
						if (err) {
							return reject(err);
						}
						if (statsData.units > 0) {
							let system = opts.system || `system:dynamodb.${table.replace(/-[A-Z0-9]{12,}$/, "")}.${entity}`;
							leo.bot.checkpoint(botId, system, {
								type: "write",
								eid: statsData.eid,
								records: recordsProcessed,
								started_timestamp: statsData.started_timestamp,
								ended_timestamp: statsData.ended_timestamp,
								source_timestamp: statsData.source_timestamp
							}, () => {
								return resolve();
							});
						} else {
							return resolve();
						}
					});
				}
			);
		});
	},
	tableOldNewProcessor: function(optionsIn) {
		let options = Object.assign({ kinesisBatchLimit: 200}, optionsIn);
		let transform = options.transform || ((e) => e);
		let self = this;
		return function(event, context, callback) {
			let streams = {};
			const oldS3Files = [];
			let batchSize = event.Records.length;
			let filePrefix = event.Records[0].eventID;
			logger.info(`batchSize=${batchSize}`);
			let localReadOpts = Object.assign({
				prefix: filePrefix,
				force: true
			}, options.read);
			if (batchSize >= options.kinesisBatchLimit) {
				logger.info(`using S3 for batchSize of ${batchSize}`);
				localReadOpts.useS3 = true;
			}
			else {
				logger.info(`using Kinesis for batchSize of ${batchSize}`);
				localReadOpts.useS3 = false;
			}

			let index = 0;
			let defaultQueue = options.defaultQueue || "Unknown";
			let resourcePrefix = sanitizePrefix(options.resourcePrefix);
			let resourceSuffix = options.eventSuffix || "_table_changes";
			let getStream = (id, queue) => {
				let key = `${id}/${queue}`;
				if (!(key in streams)) {
					streams[key] = leo.load(id, queue, localReadOpts);
					// ls.pipeline(leo.write(id), ls.toCheckpoint({
					// 	force: true
					// }));
				}
				return streams[key];
			};
			async.doWhilst(
				function (done) {
					new Promise(async (resolve, reject) => {
						let record = event.Records[index];
						let data = {
							correlation_id: {
								start: record.eventID,
								source: record.eventSourceARN.match(/:table\/(.*?)\/stream/)[1]
							},
							event: defaultQueue,
							event_source_timestamp: record.dynamodb.ApproximateCreationDateTime * 1000,
							id: context.botId,
							payload: {
								new: null,
								old: null
							},
							timestamp: Date.now(),
						};
						let eventPrefix = resourcePrefix;
						let needsComparison = false;
						if ("OldImage" in record.dynamodb) {
							let image = unmarshall(record.dynamodb.OldImage);
	
							if (image.compressedData) {
								// compressedData contains everything including hash/range
								let inflated = self.inflate(image.compressedData);
								data.payload.old = JSON.parse(inflated);
							} else if (image._s3) {
								// fetch the old data from S3
								try {
									data.payload.old = await fetchFromS3(image);
									needsComparison = true;
									oldS3Files.push(image._s3);
								} catch (e) {
									return reject(e);
								}
							} else {
								data.payload.old = image;
							}
	
							if (resourcePrefix.length === 0) {
								eventPrefix = image.partition.split(/-/)[0];
							}
						}
						if ("NewImage" in record.dynamodb) {
							let image = unmarshall(record.dynamodb.NewImage);
	
							if (image.compressedData) {
								// compressedData contains everything including hash/range
								let inflated = self.inflate(image.compressedData);
								data.payload.new = JSON.parse(inflated);
							} else if (image._s3) {
								try {
									data.payload.new = await fetchFromS3(image);
									needsComparison = true;
								} catch (e) {
									return reject(e);
								}
							} else {
								data.payload.new = image;
							}
	
							if (resourcePrefix.length === 0) {
								eventPrefix = image.partition.split(/-/)[0];
							}
						}
						if (needsComparison) {
							if (JSON.stringify(data.payload.old || {}) === JSON.stringify(data.payload.new || {})) {
								return resolve(null);
							}
						}
						data.id = `${options.botPrefix || ""}${resourcePrefix}${options.botSuffix || ""}`;
						data.event = `${eventPrefix}${resourceSuffix}`;
						let sanitizedSrc = data.correlation_id.source.replace(/-[A-Z0-9]{12,}$/, "");
						data.correlation_id.source = options.system || `system:dynamodb.${sanitizedSrc}.${eventPrefix}`;

						resolve(data);
	
					}).then(async (data) => {
						if (data) {
							data = transform(data);
							// If transform returns a Promise, await it
							if (data && typeof data.then === 'function') {
								data = await data;
							}
							if (data) {
								if (Array.isArray(data)) {
									for (const each of data) {
										let stream = getStream(each.id, each.event);
										if (!stream.write(each)) {
											await drain(stream);
										}
									}
									done();
								} else {
									let stream = getStream(data.id, data.event);
									stream.write(data) ? done() : stream.once("drain", () => done());	
								}
							} else {
								done();
							}
						} else {
							done();
						}
					}).catch((err) => {
						done(err);
					});

				},
				function() {
					index++;
					return index < event.Records.length;
				},
				function(err) {
					if (err) {
						return callback(err);
					}
					async.parallel(Object.keys(streams).map(key => {
						return function(done) {
							streams[key].end(err => {
								done(err);
							});
						};
					}), async (err, results) => {
						if (err) {
							callback(err);
						} else {
							try {

								await new Promise((resolve, reject) => {
									async.parallelLimit(oldS3Files.map((file) => {
										return function(done) {
											ls.s3.deleteObject({
												Bucket: file.bucket,
												Key: file.key,
											}).then(() => {
												done();
											}).catch((err) => {
												logger.error(err);
												done(err);
											});
										};
									}), 10, (err, results) => {
										if (err) {
											reject(err);
										} else {
											resolve(results);
										}
									});
								});
							} catch (e) {
								logger.info('not all S3 files could be removed');
								logger.info(e);
							}
							callback(null, results);
						}
					});
				}
			);
		};
		function sanitizePrefix(pfx) {
			return pfx ? pfx.trim().replace(/-$/, "").trim() : "";
		}
	},
	tableProcessor: function(event, context, callback) {	// old function for supporting old way before we had tableOldNewProcessor
		this.tableOldNewProcessor({
			botSuffix: "_entity_changes",
			defaultQueue: "Unknown",
			eventSuffix: "_changes",
		});
	}
};


function toDynamoDB(table, opts) {
	opts = Object.assign({
		records: 25,
		size: 1024 * 1024 * 2,
		time: {
			seconds: 2
		},
		maxAsyncTasks: 10,
		merge: false
	}, opts || {});

	const retryOpts = Object.assign({}, DEFAULT_RETRY, opts.retry || {});
	// `merge: true` deep-merges with lodash; a function replaces that. Records of the same key in one batch are
	// always merged; with `mergeDb` (the default whenever merge is set) the stored record is read and merged too.
	const mergeFn = typeof opts.merge === "function" ? opts.merge : merge;
	const mergeDb = !!opts.merge && opts.mergeDb !== false;

	var records;

	let key = opts.range ? (obj) => {
		return `${obj[opts.hash]}-${obj[opts.range]}`;
	} : (obj) => {
		return `${obj[opts.hash]}`;
	};
	let assign = (self, key, obj) => {
		self.data[key] = obj;
		return false;
	};
	if (opts.merge) {
		assign = (self, key, obj) => {
			if (key in self.data) {
				self.data[key] = carrySourcePosition(mergeFn(self.data[key], obj), obj);
				return true;
			} else {
				self.data[key] = obj;
				return false;
			}
		};
	}

	function reset() {
		if (opts.hash || opts.range) {
			records = {
				length: 0,
				data: {},
				push: function(obj) {
					this.length++;
					return assign(this, key(obj), obj);
				},
				map: function(each) {
					return Object.keys(this.data).map(key => each(this.data[key]));
				}
			};
		} else {
			records = [];
		}
	}
	reset();

	// The stored form of each record: compressed when large, moved to S3 when still too large for DynamoDB.
	// Cached per record so a retried batch writes the same bytes and reuses the same S3 key.
	const storedForms = new WeakMap();
	function storedForm(record) {
		if (record.compressedData || record._s3) {
			return record;
		}
		let stored = storedForms.get(record);
		if (stored) {
			return stored;
		}
		stored = record;
		const recordStr = JSON.stringify(record);
		if (Buffer.byteLength(recordStr) > GZIP_MIN) {
			stored = {
				[opts.range]: record[opts.range],
				[opts.hash]: record[opts.hash],
				compressedData: deflate(recordStr),
			};
			if (stored.compressedData.length > DYNAMODB_MAX_SIZE) {
				const file = `files/dynamodb/${table}/${record[opts.hash]}-${record[opts.range] || ''}/${uuid.v1()}.json`;
				logger.info(`DynamoDB size limit exceeded (item size is ${stored.compressedData.length}), saving to S3 instead, bucket: ${leo.configuration.s3}, file: ${file}`);
				stored = {
					[opts.range]: record[opts.range],
					[opts.hash]: record[opts.hash],
					_s3: {
						bucket: leo.configuration.s3,
						key: file,
						origPayload: recordStr,
					},
				};
			}
		}
		storedForms.set(record, stored);
		return stored;
	}

	// A stored record read back for mergeDb, decoded to the whole record.
	async function decodeStored(item) {
		if (item.compressedData) {
			return JSON.parse(inflate(item.compressedData));
		} else if (item._s3) {
			return fetchFromS3(item);
		}
		return item;
	}

	// The source position of the newest record in the batch being built, and what to report once it is written.
	let pendingPosition = null;
	let batchPosition = null;

	var retry = backoff.fibonacci({
		randomisationFactor: 0,
		initialDelay: retryOpts.initialDelay,
		maxDelay: retryOpts.maxDelay
	});
	retry.failAfter(retryOpts.failAfter);
	retry.success = function() {
		retry.reset();
		retry.emit("success");
	};
	retry.run = function(callback) {
		batchPosition = pendingPosition;
		let fail = (err) => {
			retry.removeListener('success', success);
			callback(err || 'failed');
		};
		let success = () => {
			retry.removeListener('fail', fail);
			reset();
			if (batchPosition && typeof opts.onCommit === "function") {
				opts.onCommit(batchPosition);
			}
			callback();
		};
		retry.once('fail', fail).once('success', success);

		retry.fail = function(err) {
			retry.removeListener('success', success);
			retry.removeListener('fail', fail);
			retry.reset();
			callback(err);
		};
		retry.backoff();
	};
	// Before every wait (the first of a batch and each retry), check that the Lambda has the wait plus a margin
	// left. If not, stop now with the error being retried: a run that fails is checkpointed up to its last written
	// batch, while a Lambda that times out mid-retry keeps nothing.
	retry.on('backoff', function(number, delay, err) {
		const left = remainingTime();
		if (left < delay + retryOpts.timeMargin) {
			logger.info(`Stopping: ${left} ms left in the Lambda, not enough for a ${delay} ms wait and a ${retryOpts.timeMargin} ms margin`);
			const reason = err instanceof Error ? err : new Error(`Not enough time left in the Lambda to write the batch${err ? ` (${err})` : ""}`);
			retry.fail(reason);
		}
	});
	retry.on('ready', function(number, delay) {
		if (records.length === 0) {
			retry.success();
		} else {
			logger.info("sending", records.length, number, delay);
			logger.time("dynamodb request");

			let keys = [];
			let lookup = {};
			let all = records.map((r) => {
				let wrapper = {
					PutRequest: {
						Item: r
					},
					// what goes back in the buffer on a retry: the record before any mergeDb merge, so a retried
					// batch does not apply the stored record twice
					original: r
				};
				if (mergeDb && opts.hash) {
					lookup[key(r)] = wrapper;
					keys.push({
						[opts.hash]: r[opts.hash],
						[opts.range]: opts.range && r[opts.range]
					});
				}
				return wrapper;
			});
			let getExisting = mergeDb ? ((done) => {
				leo.aws.dynamodb.batchGetTable(table, keys, {}, done);
			}) : done => done(null, []);

			let tasks = [];
			for (let ndx = 0; ndx < all.length; ndx += 25) {
				let myRecords = all.slice(ndx, ndx + 25);
				tasks.push(async function() {
					try {
						const items = myRecords.map(r => storedForm(r.PutRequest.Item));

						// anything with a '_s3' AND '_s3.origPayload' is uploaded to S3 before its pointer is written
						const s3Updates = items.filter(item => item._s3 && item._s3.origPayload);
						if (s3Updates.length > 0) {
							logger.info(`writing ${s3Updates.length} records to S3`);
							await new Promise((resolve, reject) => {
								async.parallelLimit(s3Updates.map((item) => {
									return function(done) {
										uploadToS3(item).then(() => done()).catch(done);
									};
								}), 10, (err) => err ? reject(err) : resolve());
							});
							logger.info(`finished writing ${s3Updates.length} records to S3`);
						}

						const data = await leo.aws.dynamodb.docClient.batchWrite({
							RequestItems: {
								[table]: items.map(item => ({
									PutRequest: {
										Item: item
									}
								}))
							},
							"ReturnConsumedCapacity": 'TOTAL'
						});
						const unprocessed = data && data.UnprocessedItems && data.UnprocessedItems[table];
						if (unprocessed && unprocessed.length > 0) {
							// retry only the records DynamoDB did not take, as their original (whole) records
							const byKey = new Map(myRecords.map(r => [key(r.PutRequest.Item), r]));
							const left = unprocessed.map(u => byKey.get(key(u.PutRequest.Item))).filter(r => !!r);
							logger.info(`${unprocessed.length} of ${myRecords.length} records unprocessed; backing off`);
							return {
								backoff: "unprocessed items",
								records: left.length > 0 ? left : myRecords
							};
						}
						logger.info(table, "saved");
						return {
							success: true
						};
					} catch (err) {
						const retryable = isRetryableError(err);
						logger.info(`All ${myRecords.length} records failed! Retryable: ${retryable}`, err);
						logger.error("Failed keys:", JSON.stringify(myRecords.map(r => key(r.PutRequest.Item))));
						return retryable ? {
							backoff: err,
							records: myRecords
						} : {
							fail: err,
							records: myRecords
						};
					}
				});
			}
			getExisting((err, existing) => {
				if (err) {
					return isRetryableError(err) ? retry.backoff(err) : retry.fail(err);
				}
				Promise.all((existing || []).map(async e => {
					let newObj = lookup[key(e)];
					if (newObj) {
						const stored = await decodeStored(e);
						// merge into a copy, so a merge function that edits and returns the incoming record leaves the
						// original untouched for a retry (which would otherwise merge the stored record in twice)
						const incoming = newObj.PutRequest.Item;
						newObj.PutRequest.Item = carrySourcePosition(mergeFn(stored, structuredClone(incoming)), incoming);
					}
				})).then(() => {
					async.parallelLimit(tasks, opts.maxAsyncTasks || 10, (err, results) => {
						if (err) {
							retry.fail(err);
						} else {
							let fail = false;
							let backoff = false;
							reset();
							results.map(r => {
								fail = fail || r.fail;
								backoff = backoff || r.backoff;
								if (!r.success) {
									r.records.map(m => records.push(m.original || m.PutRequest.Item));
								}
							});

							if (fail) {
								retry.fail(fail);
							} else if (backoff) {
								retry.backoff(backoff);
							} else {
								retry.success();
							}
						}
					});
				}).catch(err => retry.fail(err));
			});
		}
	});
	return ls.buffer({
		writeStream: true,
		label: "toDynamoDB",
		time: opts.time,
		size: opts.size,
		records: opts.records,
		buffer: opts.buffer,
		debug: opts.debug
	}, function(obj, done) {
		records.push(obj);
		if (obj && obj[SOURCE_POSITION]) {
			pendingPosition = obj[SOURCE_POSITION];
		}

		done(null, {
			size: obj.gzipSize,
			records: 1
		});
	}, retry.run, function flush(done) {
		logger.info("toDynamoDB On Flush");
		done();
	});
}

async function uploadToS3(item) {
	let s3Object = item._s3;
	try {
		await new Promise((resolve, reject) => {
			logger.info(`writing ${s3Object.bucket}/${s3Object.key} to S3`);
			ls.pipe(stream.Readable.from(s3Object.origPayload), ls.toS3(s3Object.bucket, s3Object.key), (err) => {
				if (err) {
					reject(err);
				} else {
					logger.info(`wrote ${s3Object.bucket}/${s3Object.key} to S3`);
					delete s3Object.origPayload;
					resolve();
				}
			});
		});
	} catch (e) {
		logger.error(`error writing to S3 for ${s3Object.bucket}/${s3Object.key}`, e);
		throw e;
	}
}
