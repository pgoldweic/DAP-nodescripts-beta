/** Regression test for the table-grouping bug behind the DAP rate-limit (429) errors (found 11/23/26)
 *
 * <p> partitionArrayIntoGroups (copied below from allSnapshots-beta.js / allIncrementals-beta.js) compares the group size
 * with ===, so when maxSimultaneousQueries is a string (as received from .env or from the Splunk add-on's command line
 * arguments) groups are never closed and ALL tables end up being retrieved concurrently. The scripts must therefore
 * convert maxSimultaneousQueries with Number(...). This test documents that behavior and checks that the scripts do so. </p>
 *
 * <p> Run with: node test/partitionGroups.test.js (or npm test) </p>
 */
const assert = require('assert')
const Fs = require('fs')
const path = require('path')

const partitionArrayIntoGroups = (inputArray, maxElements) => {
	let result = []
	let currentList = []
	let currentListIndex = 0
	for (let index=0; index < inputArray.length; index++) {
		currentList.push(inputArray[index])
		currentListIndex++
		if (currentListIndex === maxElements) {
			result.push(currentList)
			currentList = []
			currentListIndex = 0
		}
	}
	if (currentList.length > 0) {// there are a few items left to be pushed to the result
		result.push(currentList)
	}
	return result
}

const tables = Array.from({ length: 95 }, (_, i) => 'table' + i)

assert.deepStrictEqual(partitionArrayIntoGroups(tables, 10).map(g => g.length), [10, 10, 10, 10, 10, 10, 10, 10, 10, 5])
// the bug: a string group size puts every table in a single group
assert.deepStrictEqual(partitionArrayIntoGroups(tables, '10').map(g => g.length), [95])
assert.deepStrictEqual(partitionArrayIntoGroups(tables, Number('10')).map(g => g.length), [10, 10, 10, 10, 10, 10, 10, 10, 10, 5])
console.log('OK partitionArrayIntoGroups groups by a numeric size (and NOT by a string size)')

// each script must convert maxSimultaneousQueries to a number before using it
for (const script of ['allSnapshots-beta.js', 'allIncrementals-beta.js']) {
	const source = Fs.readFileSync(path.join(__dirname, '..', script), 'utf8')
	assert.ok(/maxSimultaneousQueries\s*=\s*Number\(/.test(source), script + ' should convert maxSimultaneousQueries with Number(...)')
	console.log('OK ' + script + ' converts maxSimultaneousQueries to a number')
}
console.log('PASSED partitionGroups.test.js')
