/** Shared (process-wide) client for DAP API requests, with global rate-limit coordination
 *
 * <p> 11/23/26 All DAP API calls (auth, query, job polling, object urls, listings) should go through dapRequest so that:
 *  - at most 'dap_maxConcurrentRequests' requests are in flight at any time across ALL table retrievals
 *  - consecutive requests are spaced at least 'dap_minRequestSpacingMs' apart
 *  - a 429 (Too Many Requests) response pauses ALL requests for the time given in its Retry-After header
 *    (a global cooldown), after which the request is retried (up to 'dap_maxRateLimitRetries' times) </p>
 *
 * <p> NOTE: written without optional chaining / spread syntax to remain compatible with older node versions </p>
 */
const axios = require('axios').default;

const maxConcurrentRequests = Number(process.env.dap_maxConcurrentRequests || 10) // 11/24/26 PG changed default from 3 to 10. 
const minRequestSpacingMs = Number(process.env.dap_minRequestSpacingMs || 500)
const maxRateLimitRetries = Number(process.env.dap_maxRateLimitRetries || 8)
// used when a 429 carries no (parsable) Retry-After header: doubles on each attempt, capped
const fallbackRetryAfterMs = Number(process.env.dap_fallbackRetryAfterMs || 30000)
const maxRetryAfterMs = Number(process.env.dap_maxRetryAfterMs || 300000)
const RATE_LIMIT_DEBUG_ENABLED = (process.env.RATE_LIMIT_DEBUG || 'true').toLowerCase() === 'true'

// global (process-wide) state
let activeRequests = 0
let blockedUntil = 0 // epoch ms until which no request may be sent (set upon 429s)
let nextRequestAt = 0 // epoch ms at which the next request may be sent (request spacing)
const slotWaiters = []
const stats = { requests: 0, rateLimitEvents: 0, cooldownMs: 0 }

function delay(time) {
	return new Promise(resolve => setTimeout(() => resolve(true), time))
}

function rlLog(...args) {
	if (RATE_LIMIT_DEBUG_ENABLED) console.log('[DAP RATE]', ...args) // 11/25/26 timestamp now added by runLog.js
}

console.log("DAP client settings: maxConcurrentRequests=" + maxConcurrentRequests + ", minRequestSpacingMs=" +
	minRequestSpacingMs + ", maxRateLimitRetries=" + maxRateLimitRetries + ", fallbackRetryAfterMs=" + fallbackRetryAfterMs)

/** Waits until one of the 'maxConcurrentRequests' request slots is available, and takes it
 */
const acquireSlot = async () => {
	while (activeRequests >= maxConcurrentRequests) {
		await new Promise(resolve => slotWaiters.push(resolve))
	}
	activeRequests++
}

const releaseSlot = () => {
	activeRequests--
	const next = slotWaiters.shift()
	if (next) next()
}

/** Waits for any global cooldown (from a 429) to end, and for the minimum spacing since the previous request
 */
const waitForTurn = async () => {
	for (;;) {
		const waitMs = Math.max(blockedUntil, nextRequestAt) - Date.now()
		if (waitMs <= 0) break
		await delay(waitMs)
	}
	nextRequestAt = Date.now() + minRequestSpacingMs
}

/** Returns the delay (ms) requested by a Retry-After header (either seconds or an HTTP date), or undefined
 */
const parseRetryAfterMs = (headers) => {
	const value = headers ? headers['retry-after'] : undefined
	if (value === undefined || value === null || value === '') return undefined
	const seconds = Number(value)
	if (!isNaN(seconds)) return Math.max(0, seconds * 1000)
	const date = Date.parse(value)
	if (!isNaN(date)) return Math.max(0, date - Date.now())
	return undefined
}

/** Sends a request (an axios config object) to the DAP API, coordinating with all other DAP requests in this process
 *
 * <p> 'label' identifies the request in the logs (e.g. "poll job <id>"). Errors other than 429s, or 429s that persist
 * beyond 'maxRateLimitRetries' retries, are thrown as is (log them with describeError) </p>
 */
const dapRequest = async (config, label) => {
	for (let attempt = 1; ; attempt++) {
		await acquireSlot()
		try {
			await waitForTurn()
			stats.requests++
			return await axios(config)
		} catch (error) {
			const status = error && error.response ? error.response.status : undefined
			if (status !== 429 || attempt > maxRateLimitRetries) {
				if (status === 429) rlLog(label + " still rate limited after " + maxRateLimitRetries + " retries - giving up")
				throw error
			}
			let retryAfterMs = parseRetryAfterMs(error.response.headers)
			if (retryAfterMs === undefined) retryAfterMs = fallbackRetryAfterMs * Math.pow(2, attempt - 1)
			// small random extra delay so that waiting requests do not all resume at exactly the same time
			retryAfterMs = Math.min(retryAfterMs, maxRetryAfterMs) + 1000 + Math.floor(Math.random() * 2000)
			const until = Date.now() + retryAfterMs
			stats.rateLimitEvents++
			if (until > blockedUntil) {
				stats.cooldownMs += until - Math.max(blockedUntil, Date.now())
				blockedUntil = until
				rlLog("429 on " + label + " (attempt " + attempt + ", retry-after=" + error.response.headers['retry-after'] +
					") - pausing ALL DAP requests until " + new Date(blockedUntil).toISOString() +
					" activeRequests=" + activeRequests + " queued=" + slotWaiters.length)
			} else {
				rlLog("429 on " + label + " (attempt " + attempt + ") - already paused until " + new Date(blockedUntil).toISOString())
			}
		} finally {
			releaseSlot()
		}
	}
}

/** Returns a loggable summary of an error, omitting request configuration/headers (which hold credentials and tokens)
 */
const describeError = (error) => {
	if (!error || typeof error !== 'object') return error
	if (!error.config && !error.response) {// not an axios error
		return { message: error.message, code: error.code, stack: error.stack }
	}
	const response = error.response
	return {
		message: error.message,
		code: error.code,
		method: error.config ? error.config.method : undefined,
		url: error.config ? error.config.url : undefined,
		status: response ? response.status : undefined,
		retryAfter: response && response.headers ? response.headers['retry-after'] : undefined,
		data: response ? response.data : undefined
	}
}

/** Logs a summary of all DAP requests issued by this process so far
 *
 * @param runName optional name of the run being summarized (e.g. 'incrementals' or 'snapshots'), included in the log
 * line (11/25/26) so that it is clear which kind of run has just completed
 */
const logRateLimitSummary = (runName) => {
	console.log("DAP request summary" + (runName ? " (" + runName + " run completed)" : "") + ": requests=" +
		stats.requests + ", rateLimitEvents=" + stats.rateLimitEvents + ", totalGlobalCooldownMs=" + stats.cooldownMs)
}

module.exports = { dapRequest, describeError, logRateLimitSummary }
