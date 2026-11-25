/** Run-level logging shared by the DAP retrieval scripts
 *
 * <p> 11/25/26 Makes the scripts' logs easy to follow when several runs end up in the same log file (e.g. Splunk's
 * dap2.log): </p>
 * <ul>
 * <li> every line written through console.log/info/warn/error starts with an ISO (UTC) timestamp, so that log
 *      indexers (e.g. Splunk) use the time the line was written, rather than any date that appears within it </li>
 * <li> each run starts with a '=== <script> run START ... ===' line and ends with a '=== <script> run END ... ==='
 *      line, which includes the run's exit code and duration </li>
 * <li> uncaught errors are logged in their short form (see describeError in dapClient.js) instead of as full Axios
 *      errors (which include the request's configuration and credentials) </li>
 * </ul>
 * <p> NOTE: keep this file compatible with older Node versions (no optional chaining, no spread) </p>
 */
let started = false

/** Prefixes every console line with the current time (ISO format, UTC) */
const timestampConsole = () => {
	['log', 'info', 'warn', 'error'].forEach(method => {
		const original = console[method]
		console[method] = function () {
			const args = Array.prototype.slice.call(arguments)
			const timestamp = new Date().toISOString()
			// keep a leading string as the first argument, so that format strings (e.g. '%s') still work
			if (typeof args[0] === 'string') {
				args[0] = timestamp + ' ' + args[0]
			} else {
				args.unshift(timestamp)
			}
			return original.apply(console, args)
		}
	})
}

/** Formats a duration given in milliseconds as hh:mm:ss */
const formatDuration = (ms) => {
	const totalSeconds = Math.floor(ms / 1000)
	const pad = (value) => (value < 10 ? '0' : '') + value
	return pad(Math.floor(totalSeconds / 3600)) + ':' + pad(Math.floor(totalSeconds / 60) % 60) + ':' +
		pad(totalSeconds % 60)
}

/** Starts the run's logging: timestamps all console output and logs the run's START (now) and END (on exit) lines
 *
 * @param scriptName name of the running script (e.g. 'allIncrementals-beta.js')
 */
const startRun = (scriptName) => {
	if (started) return
	started = true
	timestampConsole()
	const startedAt = Date.now()
	console.log('=== ' + scriptName + ' run START (pid ' + process.pid + ', node ' + process.version + ') ===')
	// required only now, since loading dapClient.js logs its settings (which should follow the START line)
	const { describeError } = require('./dapClient')

	process.on('uncaughtException', (error) => {
		console.error('Uncaught exception - terminating ' + scriptName + ':', describeError(error))
		process.exit(1)
	})
	process.on('unhandledRejection', (reason) => {
		console.error('Unhandled promise rejection in ' + scriptName + ':', describeError(reason))
		process.exitCode = 1
	})
	process.on('exit', (code) => {
		console.log('=== ' + scriptName + ' run END (pid ' + process.pid + ', exit code ' + code + ', duration ' +
			formatDuration(Date.now() - startedAt) + ') ===')
	})
}

module.exports = { startRun }
