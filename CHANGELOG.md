# Changelog

## November 2026: rate-limit (429) fix and clearer logs

### Rate limits (Nov 23)
- **Root cause of the 429 errors:** `maxSimultaneousQueries` could arrive as a string (e.g. from the command line, as the
  Splunk add-on passes it), and `partitionArrayIntoGroups` compared sizes with `===`, so all tables ended up in a single
  group and were retrieved at the same time. Both scripts now convert `maxSimultaneousQueries` and `sleepMilliseconds` to
  numbers.
- **New `dapClient.js`:** every DAP API request (auth, table listing, queries, job polling, object urls) now goes through
  it. It limits the number of requests in flight across the whole process, spaces requests out, and when DAP answers with
  a 429 it pauses ALL requests for the time given in the Retry-After header (plus some jitter) before retrying. Settings:
  `dap_maxConcurrentRequests` (default 10, raised from 3 on Nov 25), `dap_minRequestSpacingMs`, `dap_maxRateLimitRetries`,
  `dap_fallbackRetryAfterMs`, `dap_maxRetryAfterMs`, `RATE_LIMIT_DEBUG` (see the readme).
- The per-job polling backoff added in December 2025 was replaced by dapClient's process-wide handling.
- Errors are logged in a short form (`describeError`), which never includes credentials or auth tokens.
- Snapshots: tables retrieved successfully in a round that also had failures are now counted as successes.
- axios pinned to `^0.30.2`.

### Logging (Nov 25)
- **New `runLog.js`:** every log line starts with an ISO (UTC) timestamp, and each run starts with a
  `=== <script> run START (pid, node version) ===` line and ends with a `=== <script> run END (pid, exit code, duration) ===`
  line. Uncaught errors are logged in their short form.
- The `DAP request summary` line now names the run: `DAP request summary (incrementals run completed): ...` or
  `(snapshots run completed)`.
- The remaining full error dumps (downloads, file system) now use the short form.

### Tests (`npm test`; no requests are sent to DAP)
- `test/partitionGroups.test.js`: table grouping, and numeric `maxSimultaneousQueries` in both scripts.
- `test/dapClient.rateLimit.test.js`: concurrency limit, global pause after a 429, short error form.
- `test/runLog.test.js`: START/END lines, timestamps, short form of uncaught errors.
- `test/scripts.mockDap.test.js`: runs both scripts end to end against a mock DAP server that answers some requests with
  429s, and checks grouping, concurrency, pauses, that all tables are retrieved, that no secret or token is logged, and the
  run's log lines.
