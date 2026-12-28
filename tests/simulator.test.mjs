// node tests/simulator.test.mjs
import assert from 'node:assert';
import {simulate} from '../streamforge/web/simulator.js';

const run = (fault, atomic, backups) => { const s = simulate({fault, atomic, backups}); return {...s, total: s.count(s.end)}; };
for (const fault of ['none', 'crash', 'freeze', 'slow']) for (const backups of [true, false]) {
  const a = run(fault, true, backups);
  assert.equal(a.total, 900, `atomic must be right: ${fault} ${backups}`);
  assert.ok(a.finish !== null && a.events.every(e => e.t <= a.end));
}
assert.equal(run('none', false, true).total, 900);
for (const fault of ['crash', 'freeze', 'slow']) assert.ok(run(fault, false, true).total > 900, `naive double counts: ${fault}`);
assert.ok(run('slow', true, true).finish < run('slow', true, false).finish);
console.log('simulator ok');
