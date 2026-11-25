/** Tests runLog.js (run-level logging): runs small node programs that use it as child processes, and verifies that:
 *  - the first line of the output is the run's START line, and the last one its END line (with exit code and duration)
 *  - every log line starts with an ISO (UTC) timestamp
 *  - an uncaught Axios-like error (unhandled rejection or uncaught exception) is logged in its short form, which
 *    includes the status and Retry-After but neither the request's credentials nor its auth token
 *
 * <p> Run with: node test/runLog.test.js [scriptsFolder]
 * (scriptsFolder, where runLog.js lives, defaults to the folder above this test) </p>
 */
const assert = require('assert')
const path = require('path')
const { spawn } = require('child_process')

const scriptsFolder = path.resolve(process.argv[2] || path.join(__dirname, '..'))
const runLogPath = path.join(scriptsFolder, 'runLog.js')

const TIMESTAMP = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z /

// an error shaped like the ones Axios throws, holding credentials in its request configuration
const AXIOS_LIKE_ERROR = `Object.assign(new Error('Request failed with status code 429'), {
	config: { method: 'post', url: 'http://dap.example/dap/object/url', auth: { username: 'SECRET-ID', password: 'SECRET-PW' },
		headers: { 'x-instauth': 'SECRET-TOKEN' } },
	response: { status: 429, headers: { 'retry-after': '30' }, data: { message: 'Too Many Requests' } } })`

const runProgram = (code) => new Promise((resolve, reject) => {
	const program = "require(" + JSON.stringify(runLogPath) + ").startRun('fixture.js')\n" + code
	const child = spawn(process.execPath, ['-e', program], { cwd: scriptsFolder })
	let output = ''
	child.stdout.on('data', data => { output += data })
	child.stderr.on('data', data => { output += data })
	child.on('close', exitCode => resolve({ exitCode: exitCode, output: output }))
	child.on('error', reject)
})

const checkCommon = (run, expectedExitCode) => {
	const lines = run.output.split(/\r?\n/).filter(line => line.length > 0)
	assert.ok(/ === fixture\.js run START \(pid \d+, node v[\d.]+\) ===$/.test(lines[0]), 'first line is the START line: ' + lines[0])
	const last = lines[lines.length - 1]
	assert.ok(new RegExp(' === fixture\\.js run END \\(pid \\d+, exit code ' + expectedExitCode +
		', duration \\d\\d:\\d\\d:\\d\\d\\) ===$').test(last), 'last line is the END line: ' + last)
	assert.strictEqual(run.exitCode, expectedExitCode, 'exit code')
	// lines continuing a multi-line value (e.g. an object or a stack trace) start with blanks or closing brackets
	lines.filter(line => !/^[\s\]})]/.test(line)).forEach(line =>
		assert.ok(TIMESTAMP.test(line), 'line starts with a timestamp: ' + line))
}

const checkShortError = (run) => {
	assert.ok(run.output.indexOf('SECRET') < 0, 'output contains no credentials or tokens')
	assert.ok(/status: 429/.test(run.output), 'output contains the error status')
	assert.ok(/retryAfter: '30'/.test(run.output), 'output contains the Retry-After value')
}

const main = async () => {
	console.log('Testing runLog.js in: ' + scriptsFolder)

	let run = await runProgram("console.log('a message with an object', { a: 1, b: [1, 2, 3] })\n" +
		"console.error('an error message')\nconsole.log({ notAString: true })\nconsole.log('format %s works', 'string')")
	checkCommon(run, 0)
	assert.ok(/ format string works/.test(run.output), 'format strings still work')
	console.log('  ok: START/END lines and timestamps on a normal run')

	run = await runProgram("Promise.reject(" + AXIOS_LIKE_ERROR + ")\nsetTimeout(() => console.log('still running'), 100)")
	checkCommon(run, 1)
	assert.ok(/Unhandled promise rejection in fixture\.js:/.test(run.output), 'unhandled rejection is logged')
	assert.ok(/still running/.test(run.output), 'the run continues after an unhandled rejection')
	checkShortError(run)
	console.log('  ok: unhandled rejection of an Axios error')

	run = await runProgram("setTimeout(() => { throw " + AXIOS_LIKE_ERROR + " }, 10)")
	checkCommon(run, 1)
	assert.ok(/Uncaught exception - terminating fixture\.js:/.test(run.output), 'uncaught exception is logged')
	checkShortError(run)
	console.log('  ok: uncaught exception of an Axios error')
}

main().then(() => console.log('PASSED runLog.test.js'), error => {
	console.error('FAILED runLog.test.js:', error.message)
	process.exitCode = 1
})
