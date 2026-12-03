import assert from 'node:assert/strict';
import {RelayClient} from '../index.js';

const client = new RelayClient(process.env.RELAYDB_ENDPOINT, process.env.RELAYDB_API_KEY);
const result = await client.graphRag('knowledge', {op: 'context', query: {
  valid_at: 50,
  retrieval: {mode: 'identifier', id: 'SKU/42'},
  expansion: {entities: ['dock'], depth: 2},
}});
assert.equal(result.kind, 'context');
assert(result.evidence.some(row => row.source_id === 'manual' && row.version === 2 && row.quote.includes('not 140 W')));
assert(result.evidence.every(row => row.version === 2 || row.source_id !== 'manual'));
assert(result.paths.length > 0);
console.log('JavaScript verified the current quotation and bounded evidence paths.');
