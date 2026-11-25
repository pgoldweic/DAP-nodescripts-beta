# Canvas Data 2 (DAP) data loading scripts

This project includes 2 scripts which handle snapshot and incremental retrievals of Canvas Data 2 respectively. Files are being downloaded locally to a configured base folder. Each run of the snapshots retrieval script creates a new subfolder named 'snapshots-\<timestamp\>', while runs of the incrementals retrieval script create a subfolder named 'incrementals-\<timestamp\>'. The Incrementals script includes logic for finding the most recent file/s retrieved in previous runs for each particular table (it traverses folders previously created as it searches), extracting the timestamp of those files, and using those timestamps as the 'since' value in the next incremental retrieval of each table.  

## Installation
Type:

    npm install

## Configuration
Copy the .env.example file into your own .env file and update contents with appropriate values for your institution.
At the least, you should insert your CD2 client ID and secret as the values for 'CD2ClientID' and 'CD2Secret' in this file. All other parameters are optional. The following are default values for those parameters:

    - sleepMilliseconds: 10000 (number of milliseconds to wait while polling for job status)
    - maxSimultaneousQueries = 10 (controls the number of retrieval jobs -one per table- that are created simultaneously. The next batch of jobs will not be created until the running batch has finished downloading).
    - topFolder:. (determines the base folder for all downloads - by default it uses the current folder).
    - includeSchemaVersionInFilenames = false (controls whether file names include schema version numbers)
    - POLL_DEBUG = false (if set to true, the snapshots script logs additional debug information during job polling)

All requests to the DAP API go through dapClient.js, which coordinates them across all table retrievals running at the same time in order to respect DAP's rate limits. When DAP answers with a 429 (Too Many Requests) error, ALL requests are paused for the time given in the response's Retry-After header and the request is then retried. The following optional parameters control this behavior:

    - dap_maxConcurrentRequests = 10 (maximum number of DAP API requests in flight at any one time)
    - dap_minRequestSpacingMs = 500 (minimum number of milliseconds between consecutive DAP API requests)
    - dap_maxRateLimitRetries = 8 (number of times a rate-limited request is retried before giving up)
    - dap_fallbackRetryAfterMs = 30000 (pause used, doubling on each retry, when a 429 comes without a Retry-After header)
    - dap_maxRetryAfterMs = 300000 (upper limit for any single pause)
    - RATE_LIMIT_DEBUG = true (logs each rate-limit pause, prefixed by [DAP RATE])

## Logging
Every log line starts with its time (ISO format, UTC). Each run starts with a line such as '=== allIncrementals-beta.js run START (pid 1234, node v24.11.0) ===' and ends with a line such as '=== allIncrementals-beta.js run END (pid 1234, exit code 0, duration 00:42:10) ===', which makes it easy to tell runs apart when several of them log to the same file. Errors are logged in a short form, which never includes credentials or auth tokens.

## Testing
The tests run against a local mock server (no requests are sent to DAP). Type:

    npm test

## Usage
To run a full set of snapshot retrievals, type:

    npm run snapshots 

To run a full set of incremental retrievals, type:

    npm run incrementals  