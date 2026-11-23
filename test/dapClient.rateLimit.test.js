/** Tests the global rate-limit coordination in dapClient.js against a local mock DAP server (no real DAP calls are made)
 *
 * <p> The mock server answers 2 of the requests with a 429 (Retry-After: 2 seconds) while 20 requests are issued concurrently.
 * Verifies that:
 *  - every request eventually succeeds (429s are retried)
 *  - no more than dap_maxConcurrentRequests requests are ever in flight at the same time
 *  - once a 429 is received, NO request (from any caller) is sent until its Retry-After period is over
 *  - describeError output does not expose credentials or auth tokens </p>
 *
 * <p> Run with: node test/dapClient.rateLimit.test.js (or npm test) </p>
 */
const assert = require('assert')
const http = require('http')

process.env.dap_maxConcurrentRequests = '3'
process.env.dap_minRequestSpacingMs = '50'
const { dapRequest, describeError, logRateLimitSummary } = require('../dapClient')
const axios = require('axios').default

const MAX_CONCURRENT = 3
const RETRY_AFTER_SECONDS = 2
const RATE_LIMITED_REQUESTS = [5, 12] // (1-based) order of arrival of the requests answered with a 429
const RESPONSE_DELAY_MS = 150
// requests arriving this soon after a 429 was sent may have been sent before the client could see the 429
const TOLERANCE_MS = 100

let inFlight = 0
let maxInFlight = 0
let received = 0
let cooldowns = [] // [{ from, until }] periods announced by the mock server's 429s
let requestTimes = []

const server = http.createServer((req, res) => {
	inFlight++
	maxInFlight = Math.max(maxInFlight, inFlight)
	received++
	requestTimes.push(Date.now())
	const limited = RATE_LIMITED_REQUESTS.indexOf(received) >= 0
	setTimeout(() => {
		inFlight--
		if (limited) {
			const now = Date.now()
			cooldowns.push({ from: now + TOLERANCE_MS, until: now + RETRY_AFTER_SECONDS * 1000 })
			res.writeHead(429, { 'retry-after': String(RETRY_AFTER_SECONDS) })
			return res.end('{"message":"Too Many Requests"}')
		}
		res.writeHead(200, { 'content-type': 'application/json' })
		res.end('{"ok":true}')
	}, RESPONSE_DELAY_MS)
})

const run = async () => {
	await new Promise(resolve => server.listen(0, '127.0.0.1', resolve))
	const baseUrl = 'http://127.0.0.1:' + server.address().port
	try {
		const started = Date.now()
		const results = await Promise.all(Array.from({ length: 20 }, (_, i) =>
			dapRequest({ method: 'GET', url: baseUrl + '/dap/job/' + i, headers: { 'x-instauth': 'SECRET-TOKEN' } }, 'test request ' + i)
				.then(response => response.status, error => 'ERROR ' + error.message)))
		const elapsedMs = Date.now() - started
		logRateLimitSummary()

		assert.deepStrictEqual(results, Array(20).fill(200), 'all requests should eventually succeed: ' + results)
		assert.ok(maxInFlight <= MAX_CONCURRENT, 'at most ' + MAX_CONCURRENT + ' requests in flight, saw ' + maxInFlight)
		assert.strictEqual(cooldowns.length, RATE_LIMITED_REQUESTS.length, 'mock server should have sent 2 rate-limit responses')
		const sentDuringCooldown = requestTimes.filter(t => cooldowns.some(c => t >= c.from && t < c.until))
		assert.strictEqual(sentDuringCooldown.length, 0,
			sentDuringCooldown.length + ' request(s) were sent while the client should have been paused')
		assert.ok(elapsedMs >= RATE_LIMITED_REQUESTS.length * RETRY_AFTER_SECONDS * 1000,
			'both Retry-After periods should have been honored (elapsed ' + elapsedMs + ' ms)')
		console.log('OK rate limiting: 20 requests, maxInFlight=' + maxInFlight + ', received=' + received + ', elapsedMs=' + elapsedMs)

		// describeError must not expose the basic auth credentials or the x-instauth token
		let caught
		try {// (treating every status as an error makes axios throw an error carrying the full request config)
			await axios({ method: 'POST', url: baseUrl + '/ids/auth/login', auth: { username: 'CLIENT-ID', password: 'CLIENT-SECRET' },
				headers: { 'x-instauth': 'SECRET-TOKEN' }, validateStatus: () => false })
		} catch (error) {
			caught = error
		}
		assert.ok(caught, 'expected an axios error')
		const described = JSON.stringify(describeError(caught))
		assert.ok(!/SECRET|CLIENT-ID/.test(described), 'describeError leaked credentials: ' + described)
		assert.ok(/"status":/.test(described), 'describeError should include the status: ' + described)
		console.log('OK describeError: ' + described)
	} finally {
		server.close()
	}
}

run().then(() => console.log('PASSED dapClient.rateLimit.test.js'), error => {
	console.error('FAILED dapClient.rateLimit.test.js:', error.message)
	server.close()
	process.exitCode = 1
})
