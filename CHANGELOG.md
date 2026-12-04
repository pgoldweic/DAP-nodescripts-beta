# Changelog

## December 2026: dependency updates

- The Dependabot updates merged on GitHub between May and November 2026 (axios 0.30.2 → 0.34.0, form-data 4.0.4 →
  4.0.6, lodash 4.17.21 → 4.18.1, jws 3.2.2 → 3.2.3) were merged with the November 2026 work below.
- `package.json` now pins axios to `^0.34.0`. It still said `^0.30.2` (0.30.x only), which no longer matched
  `package-lock.json`, so `npm ci` refused to install.
- follow-redirects 1.15.9 → 1.16.3 ([GHSA-r4q5-vmmm-2653](https://github.com/advisories/GHSA-r4q5-vmmm-2653): older
  versions could forward custom authentication headers, such as the DAP bearer token, to a different domain when
  following a redirect). Only `package-lock.json` changed, since axios accepts `^1.15.4`.
- `npm audit` reports no vulnerabilities, and `npm test` passes.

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
