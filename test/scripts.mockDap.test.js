/** End-to-end test: runs the real allSnapshots-beta.js / allIncrementals-beta.js scripts against a local mock DAP server
 *
 * <p> No requests are sent to DAP. The mock server answers auth, table listing, query, job polling and object url requests,
 * and answers a few of them with a 429 (Too Many Requests, Retry-After: 1 second). Verifies that:
 *  - no more than maxSimultaneousQueries tables are being retrieved at the same time (table grouping works)
 *  - no more than dap_maxConcurrentRequests DAP requests are in flight at the same time
 *  - once a 429 is received, no request is sent until its Retry-After period is over
 *  - every table is still retrieved successfully (429s are retried)
 *  - the script output (i.e. what ends up in dap2.log) contains neither the client secret nor the auth token
 *  - the output starts with the run's START line, ends with its END line, and every log line starts with a timestamp </p>
 *
 * <p> Settings are passed both as command line args (as the Splunk add-on does) and as environment variables (as the
 * standalone scripts expect), so this same test works for both versions of the scripts. </p>
 *
 * <p> Run with: node test/scripts.mockDap.test.js [scriptsFolder] [scriptName ...]
 * (scriptsFolder defaults to the folder above this test, scriptName to both scripts) </p>
 */
const assert = require('assert')
const http = require('http')
const os = require('os')
const path = require('path')
const Fs = require('fs')
const { spawn } = require('child_process')
const jwts = require('jsonwebtoken')

const scriptsFolder = path.resolve(process.argv[2] || path.join(__dirname, '..'))
const scriptNames = process.argv.length > 3 ? process.argv.slice(3) : ['allSnapshots-beta.js', 'allIncrementals-beta.js']

const TABLES = Array.from({ length: 12 }, (_, i) => 'table' + i)
const MAX_SIMULTANEOUS_QUERIES = 4
const MAX_CONCURRENT_REQUESTS = 3
const CLIENT_ID = 'TEST-CLIENT-ID'
const CLIENT_SECRET = 'TEST-CLIENT-SECRET-VALUE'
const TOKEN = jwts.sign({ sub: 'mock' }, 'mock-signing-key', { expiresIn: 3600 })
const RETRY_AFTER_SECONDS = 1
const TOLERANCE_MS = 100 // requests arriving this soon after a 429 may have been sent before the client could see it
const SCRIPT_TIMEOUT_MS = 120000
const TIMESTAMP = '\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d\\.\\d{3}Z'

const runScript = (scriptName) => new Promise((resolve, reject) => {
	const state = {
		inFlight: 0, maxInFlight: 0,
		activeTables: 0, maxActiveTables: 0,
		queries: 0, objectUrlRequests: 0, completedTables: new Set(),
		polls: {}, cooldowns: [], requestTimes: []
	}
	const send = (res, status, body, headers) => {
		res.writeHead(status, Object.assign({ 'content-type': 'application/json' }, headers || {}))
		res.end(JSON.stringify(body))
	}
	const rateLimit = (res) => {
		const now = Date.now()
		state.cooldowns.push({ from: now + TOLERANCE_MS, until: now + RETRY_AFTER_SECONDS * 1000 })
		send(res, 429, { message: 'Too Many Requests' }, { 'retry-after': String(RETRY_AFTER_SECONDS) })
	}
	const server = http.createServer((req, res) => {
		let body = ''
		req.on('data', chunk => { body += chunk })
		req.on('end', () => {
			state.inFlight++
			state.maxInFlight = Math.max(state.maxInFlight, state.inFlight)
			state.requestTimes.push(Date.now())
			setTimeout(() => {
				state.inFlight--
				const url = req.url
				let match
				if (url === '/ids/auth/login') {
					return send(res, 200, { access_token: TOKEN, expires_in: 3600 })
				}
				if (req.method === 'GET' && url === '/dap/query/canvas/table') {
					return send(res, 200, { tables: TABLES })
				}
				if ((match = url.match(/^\/dap\/query\/canvas\/table\/([^/]+)\/data$/))) {
					state.queries++
					if (state.queries === 3) return rateLimit(res)
					state.activeTables++
					state.maxActiveTables = Math.max(state.maxActiveTables, state.activeTables)
					return send(res, 200, { id: 'job-' + match[1], status: 'running' })
				}
				if ((match = url.match(/^\/dap\/job\/job-(.+)$/))) {
					const table = match[1]
					state.polls[table] = (state.polls[table] || 0) + 1
					if (state.polls[table] === 1) return send(res, 200, { id: 'job-' + table, status: 'running' })
					return send(res, 200, { id: 'job-' + table, status: 'complete', at: new Date().toISOString(),
						until: new Date().toISOString(), schema_version: 1, objects: [{ id: table + '-object' }] })
				}
				if (url === '/dap/object/url') {
					state.objectUrlRequests++
					if (state.objectUrlRequests === 2) return rateLimit(res)
					const objects = JSON.parse(body || '[]')
					const table = objects.length ? objects[0].id.replace(/-object$/, '') : undefined
					if (table && !state.completedTables.has(table)) {
						state.completedTables.add(table)
						state.activeTables--
					}
					return send(res, 200, { urls: {} }) // no files to download
				}
				send(res, 404, { message: 'not mocked: ' + req.method + ' ' + url })
			}, 50)
		})
	})

	server.listen(0, '127.0.0.1', () => {
		const baseUrl = 'http://127.0.0.1:' + server.address().port
		const topFolder = Fs.mkdtempSync(path.join(os.tmpdir(), 'dap-mock-'))
		const env = Object.assign({}, process.env, {
			dap_URL: baseUrl, CD2ClientID: CLIENT_ID, CD2Secret: CLIENT_SECRET, sleepMilliseconds: '200',
			dap_maxSimultQueries: String(MAX_SIMULTANEOUS_QUERIES), topFolder: topFolder,
			dap_maxConcurrentRequests: String(MAX_CONCURRENT_REQUESTS), dap_minRequestSpacingMs: '20', POLL_DEBUG: 'true'
		})
		const child = spawn(process.execPath, [path.join(scriptsFolder, scriptName), baseUrl, CLIENT_ID, CLIENT_SECRET, '200',
			String(MAX_SIMULTANEOUS_QUERIES), topFolder], { env: env, cwd: scriptsFolder })
		let output = ''
		child.stdout.on('data', data => { output += data })
		child.stderr.on('data', data => { output += data })
		const timer = setTimeout(() => child.kill(), SCRIPT_TIMEOUT_MS)
		child.on('close', (code) => {
			clearTimeout(timer)
			server.close()
			Fs.rmSync ? Fs.rmSync(topFolder, { recursive: true, force: true }) : undefined
			resolve({ code: code, output: output, state: state })
		})
		child.on('error', reject)
	})
})

const checkRun = (scriptName, run) => {
	const state = run.state
	const failures = []
	const check = (condition, message) => { if (!condition) failures.push(message) }
	check(run.code === 0, 'script exited with code ' + run.code)
	check(state.maxActiveTables <= MAX_SIMULTANEOUS_QUERIES,
		'at most ' + MAX_SIMULTANEOUS_QUERIES + ' tables should be retrieved at the same time, saw ' + state.maxActiveTables)
	check(state.maxInFlight <= MAX_CONCURRENT_REQUESTS,
		'at most ' + MAX_CONCURRENT_REQUESTS + ' DAP requests should be in flight, saw ' + state.maxInFlight)
	const sentDuringCooldown = state.requestTimes.filter(t => state.cooldowns.some(c => t >= c.from && t < c.until)).length
	check(sentDuringCooldown === 0, sentDuringCooldown + ' request(s) were sent while the client should have been paused')
	check(state.completedTables.size === TABLES.length,
		'all ' + TABLES.length + ' tables should be retrieved, got ' + state.completedTables.size)
	check(run.output.indexOf(CLIENT_SECRET) < 0, 'output contains the client secret')
	check(run.output.indexOf(TOKEN) < 0, 'output contains the auth token')
	// 11/25/26 run logging (runLog.js): START/END lines and timestamps on every log line
	const lines = run.output.split(/\r?\n/).filter(line => line.length > 0)
	check(new RegExp('^' + TIMESTAMP + ' === ' + scriptName + ' run START ').test(lines[0]),
		'the first output line should be the run\'s START line, got: ' + lines[0])
	check(new RegExp('^' + TIMESTAMP + ' === ' + scriptName + ' run END \\(pid \\d+, exit code 0, ').test(lines[lines.length - 1]),
		'the last output line should be the run\'s END line, got: ' + lines[lines.length - 1])
	// lines continuing a multi-line value (e.g. an object or array) start with blanks or closing brackets
	const untimed = lines.filter(line => !/^[\s\]})]/.test(line) && !new RegExp('^' + TIMESTAMP + ' ').test(line))
	check(untimed.length === 0, untimed.length + ' log line(s) do not start with a timestamp, e.g.: ' + untimed[0])
	const runName = /incremental/i.test(scriptName) ? 'incrementals' : 'snapshots'
	check(run.output.indexOf('DAP request summary (' + runName + ' run completed): ') >= 0,
		'the DAP request summary line should name the ' + runName + ' run')
	console.log(scriptName + ': exit=' + run.code + ' maxActiveTables=' + state.maxActiveTables + ' maxInFlight=' + state.maxInFlight +
		' rateLimited=' + state.cooldowns.length + ' sentDuringCooldown=' + sentDuringCooldown +
		' tablesRetrieved=' + state.completedTables.size + '/' + TABLES.length)
	failures.forEach(message => console.log('  FAIL ' + message))
	return failures.length === 0
}

const main = async () => {
	console.log('Testing scripts in: ' + scriptsFolder)
	let allPassed = true
	for (const scriptName of scriptNames) {
		const run = await runScript(scriptName)
		if (process.env.SHOW_SCRIPT_OUTPUT === 'true') console.log(run.output)
		allPassed = checkRun(scriptName, run) && allPassed
	}
	assert.ok(allPassed, 'some checks failed (set SHOW_SCRIPT_OUTPUT=true to see the scripts\' output)')
}

main().then(() => console.log('PASSED scripts.mockDap.test.js'), error => {
	console.error('FAILED scripts.mockDap.test.js:', error.message)
	process.exitCode = 1
})
