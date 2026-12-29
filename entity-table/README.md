LEO Quick Start Guide: https://github.com/LeoPlatform/Leo

# Index
 * [Creating a checksum bot](#creating-a-checksum-bot)

# Working with aggregate data

#### NPM Requirements
 * leo-connector-entity-table: 2.1.0+

## Step 1: Loading data into the entities table
Create a new bot to load entities from a queue:
```javascript
const config = require('leo-config');
const entityTable = require('leo-connector-entity-table');
const queueName = "example_queue_1";

// parameters:
// entity table name
// queue name to read data from
// function to transform the data for insertion into the entities table
entityTable.loadFromQueue(config.entityTableName, queueName, payloadTransform, {
    botId: context.botId,
    batchRecords: 25, 
    merge: false
}).then(() => {
    console.log(`Completed. Remaining Time:`, context.getRemainingTimeInMillis());
    callback();
}).catch(callback);

const payloadTransform = (payload, hash) => {
    // create a hash from the payload id and queueName. This expects payload to have an id.
    // this will create a string that looks like: `${queueName}-[0-9]`
    let hashed = hash(queueName, payload.id);

    // if you have created the entity type id as a string, make sure to convert the id to a string or it will fail.
    // otherwise convert to integer (else it will fail as well).
    let id = payload.id.toString();
    // let id = parseInt(payload.id);

    // The entity table will be filled out with the payload
    return Object.assign({}, payload, {
        id: id, 
        partition: hashed
    });
};
```
In the package.json, be sure to add the entity table name and set the trigger to be the queue you’re reading from.
Example package.json:
```json
{
    "name": "1-SampleEntityLoader",
    "version": "1.0.0",
    "description": "Takes data from a queue and loads into the entity table (DynamoDB)",
    "main": "index.js",
    "directories": {
        "test": "test"
    },  
    "scripts": {
        "test": "leo-cli test . "
    },  
    "config": {
        "leo": {
            "type": "cron",
            "memory": 128,
            "timeout": 300,
            "role": "LeoEntitiesChangesRole",
            "env": {
                "entityTableName": {
                    "Fn::Sub": "${Entities}"
                }   
            },  
            "cron": {
                "settings": {}, 
                "triggers": [
                    "example_queue_1"
                ]   
            }   
        }   
    }   
}
```

### Loading options (4.0.6+)

These go in the last argument to `loadFromQueue` (or `load`).

* **`merge`**: `false` (the default) writes each record as it is; the last record for a key in a batch wins.
  `true` deep-merges records of the same key with lodash. A function `(existing, incoming) => merged` replaces
  lodash: it is called for records of the same key in one batch, oldest first, and its return value is stored.
* **`mergeDb`**: with `merge` set, the stored record is read back (decompressed or fetched from S3) and merged
  into the incoming one before it is written. Defaults to `true`; pass `false` to merge only within a batch, with
  no read.
* **`retry`**: `{ initialDelay, maxDelay, failAfter, timeMargin }` for a batch that DynamoDB throttles or partly
  rejects. Defaults: `{ initialDelay: 100, maxDelay: 5000, failAfter: 20, timeMargin: 10000 }`, a fibonacci backoff
  of about a minute. Throttles and transient errors are recognised for both AWS SDK v2 and v3 (`isRetryableError` is
  exported). Inside a Lambda run by the leo cron wrapper, a wait starts only if the invocation has that wait plus
  `timeMargin` left; otherwise the run stops with the error, and the progress it made is checkpointed.

Records are compressed when their JSON is larger than 5,000 bytes and moved to S3 when still larger than DynamoDB's
item limit. Both happen when the batch is written, after any merge.

If a run fails, `loadFromQueue` checkpoints the last event whose batch was fully written, so the next run starts
there instead of re-writing the whole run. A successful run checkpoints the last event read, as before.

`capabilities` lists what the installed version supports (`mergeFunction`, `mergeDb`, `retriesThrottles`,
`checkpointsOnFailure`), for a caller that must not run on an older connector:

```javascript
const entityTable = require('leo-connector-entity-table');
if (!entityTable.capabilities || !entityTable.capabilities.mergeFunction) {
    throw new Error('leo-connector-entity-table 4.0.6 or later is required');
}
```

## Step 2: Write entity changes to a queue
If you already have a entity table processor bot setup, you can skip this step.
For this step, you'll need to have 1 entity change processor that contains a single line:
```javascript
exports.handler = require("leo-connector-entity-table").tableProcessor;
```
And make sure the bot has the proper role:
```json
{
  "name": "2-EntityChangeProcessor",
  "version": "1.0.0",
  "description": "Reads from DynamoDB entity table and writes to a queue with entity changes",
  "main": "index.js",
  "directories": {
    "test": "test"
  },  
  "scripts": {
    "test": "leo-cli test . "
  },  
  "config": {
    "leo": {
      "type": "bot",
      "memory": 256,
      "timeout": 30, 
      "role": "LeoEntitiesChangesRole",
      "env": {}, 
      "cron": {
        "settings": {}
      }   
    }   
  }
}
```
## Step 3: Aggregate data and load it into the aggregations table
```javascript
const leo = require("leo-sdk");
const config = require("leo-config");
const ls = leo.streams;
const agg = require("leo-connector-entity-table/lib/aggregations.js");
// give your entity a name. This will be used in the aggregations table to prefix id and will be appended to bucket.
const entity = 'example';

exports.handler = require("leo-sdk/wrappers/cron.js")((event, context, callback) => {
    let source = Object.assign({
        // this should be the queue name you've been using all along, but with “_changes” appended.
        source: "example_queue_1_changes"
    }, event).source;

    let stats = ls.stats(context.botId, source);
    ls.pipe(
        leo.read(context.botId, source)
        , stats
        // run the aggregator an the aggreations table, pass in the entity name, and transform the payload
        , agg.aggregator(config.aggregationTableName, entity, payload => [transformChanges(payload)])
        , err => {
            if (err) {
                callback(err);
            } else {
                let statsData = stats.get();
                stats.checkpoint((err) => {
                    if (err) {
                        return callback(err);
                    }   
                    if (statsData.units > 0) {
                        leo.bot.checkpoint(context.botId, `system:dynamodb.${config.aggregationTableName.replace(/-[A-Z0-9]{12}$/, "")}.${entity}`, {
                            type: "write",
                            eid: statsData.eid,
                            records: statsData.units,
                            started_timestamp: statsData.started_timestamp,
                            ended_timestamp: statsData.ended_timestamp,
                            source_timestamp: statsData.source_timestamp
                        }, () => {
                            callback();
                        }); 
                    } else {
                        callback();
                    }   
                }); 
            }   
        }
    ); 
});

const transformChanges = payload => ({
    // will be used to prefix id and append to bucket in the aggregations table
    entity: entity,
    id: payload.id,
    aggregate: {
        timestamp: payload.updated,
        // select the bucket(s) you would like to put the data into.
        // available options: alltime, quarterly, monthly, weekly, daily, hourly, minutely, or you can type in a custom dateformat
        // you can aggregate data into more than one timeframe.
        // If you have alltime, every time data is pushed, it will be stored with an alltime postfix
        // If you have quarterly, only 1 data set per quarter will be saved for this object
        // If you have Monthly, only 1 data set per month will be saved for this object
        // etc… for weekly, daily, hourly, minutely.
        buckets: ["alltime", "hourly", "minutely"]
    },  
    data: {
        // always run first on the ID
        id: agg.first(Date.now(), payload.id),
        // store the last payload
        payload: agg.last(Date.now(), payload)
    }   
});
```
package.json
```json
{
    "name": "SampleEntityChanges",
    "version": "1.0.0",
    "description": "",
    "main": "index.js",
    "directories": {
        "test": "test"
    },
    "scripts": {
        "test": "leo-cli test ."
    },
    "config": {
        "leo": {
            "type": "cron",
            "memory": 128,
            "timeout": 300,
            "role": "LeoEntitiesChangesRole",
            "env": {
                "aggregationTableName": {
                    "Fn::Sub": "${Aggregations}"
                }
            },
            "cron": {
                "settings": {},
                "triggers": [
                    "enriched_numbers_changes"
                ]
            }
        }
    }
}
```

## Step 4: Process old/new aggregate data
Create a bot to process old/new data. It's just a single command with configuration parameters:
```javascript
exports.handler = require("leo-connector-entity-table").tableOldNewProcessor({
    defaultQueue: "sample_aggregation_changes",
    resourcePrefix: "sample",
    eventSuffix: "_aggregations",
    botSuffix: "_aggregation_changes"
});
```
package.json
```json
{
  "name": "SampleEntityAggregations",
  "version": "1.0.0",
  "description": "Reads from DynamoDB entity table and writes to a queue with entity changes",
  "main": "index.js",
  "directories": {
    "test": "test"
  },
  "scripts": {
    "test": "leo-cli test . "
  },
  "config": {
    "leo": {
      "type": "bot",
      "memory": 256,
      "timeout": 30,
      "role": "LeoEntitiesChangesRole",
      "env": {},
      "cron": {
        "settings": {}
      }
    }
  }
}
```

## Available Aggregate functions
`sum(field)`

Gets the sum of all of this field for the selected buckets.
##### Example
```javascript
data: {
	totalAmountSpent: sum(payload.paymentAmount)
}
```

`min(field)`

Gets the min value for this field for the selected buckets.
##### Example
```javascript
data: {
	minPayment: min(payload.paymentAmount)
}
```

`max(field)`

Gets the max value for this field for the selected buckets.
##### Example
```javascript
data: {
	maxPayment: max(payload.paymentAmount)
}
```

`countChanges(field)`

Counts the number of times this field has changed for the selected buckets.
##### Example
Counting the number of times the temperature has changed in the given time period (see selected buckets).
```javascript
data: {
	totalChanges: countChanges(payload.currentTemperature)
}
```

`last(date, field)`

Gets the last value of the selected field prior to selected date.
##### Example
```javascript
data: {
	lastOrderId: last(payload.date_created, payload.id)
}
```

`first(date, field)`

Gets the first value of the selected field for the selected bucket (see bucket options).
##### Example
```javascript
data: {
	firstOrderId: first(payload.date_created, payload.id)
}
```

`hash(key, function)`

Create a hash somehow.
##### Example

`aggregator(tableName, namespace, transformFunction)`

Create an aggregation from a selected namespace and transformed data using the available functions.
##### Example
```javascript
aggregator(config.aggregationTableName, entity, payload => [transformChanges(payload)])

const transformChanges = payload => ({
	entity: entity,
	id: payload.id,
	aggregate: {
		timestamp: payload.updated,
		buckets: ["alltime", "hourly", "minutely"]
	},
	data: {
		firstOrderId: first(payload.date_created, payload.id),
		lastOrderId: last(payload.date_created, payload.id),
		totalAmountSpent: sum(payload.payments),
	}
});
```

## Available querying functions
getCurrent
getCurrentMeta
query

## Support
Want to hire an expert, or need technical support? Reach out to the Leo team: https://leoinsights.com/contact
