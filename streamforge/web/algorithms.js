import {$, num, el, svg, api, calm} from './ui.js';
import {simulate} from './simulator.js';

// ---------- 1. trace real code on the visitor's text ----------
const SAMPLES = {
  wordcount: 'the cat sat on the mat\nthe dog sat on the log\na cat and a dog ran\nthe cat ran to the log',
  weblog: '10.0.0.1 GET /cart 200 1200\n10.0.0.2 GET / 200 800\n10.0.0.3 GET /cart 404 150\n10.0.0.1 GET / 200 900',
  maxtemp: 'Chennai,38.5\nPune,31.0\nChennai,41.2\nPune,29.4', factors: '9999999967\n1234567891\n1000000000\n7777777777',
};
const sample = j => SAMPLES[j] || SAMPLES.wordcount;
let traced = null, key = null;
api('/api/options').then(o => {
  for (const id of ['f-job', 't-job']) $(id).replaceChildren(...o.jobs.map(j => el('option', {value: j.name}, j.description)));
  $('t-text').value = sample('wordcount'); run();
}).catch(e => $('t-error').textContent = e.message);
let last = 'wordcount';
$('t-job').onchange = () => { if ($('t-text').value === sample(last)) $('t-text').value = sample($('t-job').value); last = $('t-job').value; run(); };
$('trace-form').onsubmit = e => { e.preventDefault(); run(); };

async function run() {
  $('t-error').textContent = '';
  try {
    traced = await api('/api/trace', {job: $('t-job').value, text: $('t-text').value, lines_per_task: +$('t-lines').value, partitions: +$('t-parts').value});
    const keys = Object.keys(traced.partition); key = keys[0] ?? null;
    drawTrace();
  } catch (e) { $('t-error').textContent = e.message; }
}
function chip(k, text) {
  const pick = () => { key = k; mark(); };
  return el('button', {type: 'button', className: 'chip', onmouseenter: pick, onfocus: pick, onclick: pick}, text);
}
function drawTrace() {
  const d = traced, sent = d.tasks.reduce((n, t) => n + Object.keys(t.output).length, 0), emitted = d.tasks.reduce((n, t) => n + t.emitted, 0);
  const op = d.merge === 'max' ? v => v.length > 1 ? `max(${v.map(num).join(', ')}) = ` : '' : v => v.length > 1 ? v.map(num).join(' + ') + ' = ' : '';
  const tag = (c, k) => { c.dataset.k = k; return c; };
  $('trace').replaceChildren(
    el('div', {className: 'col'}, el('h2', {}, 'Map and combine'), el('p', {}, `Map emitted ${num(emitted)} pairs. Combining inside each task leaves ${num(sent)} to send.`),
      ...d.tasks.map((t, i) => el('div', {className: 'card'}, el('h3', {}, `Map task ${i}`), ...t.lines.map(l => el('q', {}, l)),
        el('div', {className: 'chips'}, ...Object.entries(t.output).map(([k, v]) => tag(chip(k, `${k}: ${num(v)}`), k)))))),
    el('div', {className: 'col shuffle'}, el('h2', {}, 'Shuffle'), el('p', {}, 'The key alone decides the partition, so every map task sends the same key to the same place. Point at any key to follow it.'), el('div', {className: 'math', id: 'math'})),
    el('div', {className: 'col reduce'}, el('h2', {}, 'Reduce'), el('p', {}, 'Each partition combines the values it received.'),
      ...d.reducers.map((rows, p) => el('div', {className: 'card'}, el('h3', {}, `Partition ${p}`),
        rows.length ? el('div', {className: 'chips'}, ...rows.map(r => tag(chip(r.key, `${r.key}: ${op(r.values)}${num(r.result)}`), r.key))) : el('p', {className: 'empty'}, 'No key landed here')))));
  mark();
}
function mark() {
  document.querySelectorAll('.chip').forEach(c => c.classList.toggle('on', c.dataset.k === key));
  if (key === null) { $('math').textContent = 'This input produced no pairs.'; return; }
  const n = traced.reducers.length, from = traced.tasks.flatMap((t, i) => key in t.output ? [i] : []);
  $('math').replaceChildren(`key "${key}"`, el('br'), `crc32 = ${traced.crc[key]}`, el('br'), `${traced.crc[key]} % ${n} = ${traced.partition[key]}`, el('br'), `from map task ${from.join(', ')}`, el('br'), `to partition ${traced.partition[key]}`);
}

// ---------- 2. failure simulator ----------
let sim, playing = 0;
const pick = n => document.querySelector(`input[name=${n}]:checked`).value;
function load() {
  stop(); sim = simulate({fault: pick('fault'), atomic: pick('commit') === 'atomic', backups: pick('backup') === 'on'});
  $('s-time').max = sim.end; $('s-time').value = sim.end; show();
}
function show() {
  const t = +$('s-time').value, W = $('lanes').clientWidth, over = t >= sim.end, count = sim.count(t);
  $('s-now').textContent = t.toFixed(1) + ' s'; $('s-count').textContent = num(count);
  $('s-verdict').textContent = !over ? 'Running…' : count === sim.expected
    ? `Correct. The job finished at ${sim.finish.toFixed(1)} s` + (sim.bars.some(b => b.outcome === 'rejected') ? ', and the late duplicate was rejected.' : '.')
    : `Wrong: ${num(count - sim.expected)} records were counted twice. Saving and acknowledging in two steps leaves a gap; one atomic step closes it.`;
  $('s-events').replaceChildren(...(sim.events.filter(e => e.t <= t).map(e => el('li', {}, el('span', {className: 'dot ' + e.level}), el('time', {}, e.t.toFixed(1) + ' s'), el('span', {}, e.text)))));
  if (!W) return;
  const L = 70, x = s => L + (W - L - 12) * s / Math.max(sim.end, 4), out = [svg('defs', {})];
  const hatch = svg('pattern', {id: 'hatch', width: 7, height: 7, patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)'}); hatch.append(svg('rect', {width: 7, height: 7, fill: 'var(--panel)'}), svg('rect', {width: 3, height: 7, fill: 'var(--axis)'})); out[0].append(hatch);
  for (let s = 0; s <= Math.max(sim.end, 4); s++) out.push(svg('line', {x1: x(s), x2: x(s), y1: 6, y2: 202, stroke: 'var(--grid)'}), svg('text', {x: x(s), y: 220, 'text-anchor': 'middle'}, s + ' s'));
  ['A', 'B', 'C'].forEach((w, i) => out.push(svg('text', {x: 0, y: 44 + i * 66, style: 'font-size:14px;fill:var(--ink)'}, 'Worker ' + w)));
  for (const b of sim.bars) {
    if (b.start > t) continue;
    const y = 14 + 'ABC'.indexOf(b.worker) * 66, end = Math.min(b.end, t), over = b.end <= t, o = over ? b.outcome : 'running';
    const fill = {running: 'var(--axis)', counted: b.kind === 'first' ? 'var(--cold)' : 'var(--hot)', rejected: 'url(#hatch)', crash: 'var(--critical)', double: 'var(--critical)'}[o], w = Math.max(1, x(end) - x(b.start) - 2);
    const word = {crash: 'crash', double: 'counted twice', rejected: 'rejected'}[o], text = `${b.task}${word && w > 110 ? ' ' + word : ''}`;
    const bar = svg('rect', {x: x(b.start), y, width: w, height: 50, rx: 4, fill}); bar.append(svg('title', {}, `Task ${b.task} on worker ${b.worker}, ${b.start.toFixed(1)} to ${end.toFixed(1)} s${word ? ', ' + word : ''}`)); out.push(bar);
    if (w > 16) { if (o === 'rejected') out.push(svg('rect', {x: x(b.start) + 5, y: y + 15, width: Math.min(w - 10, 12 + text.length * 7.5), height: 20, rx: 3, fill: 'var(--panel)'}));
      out.push(svg('text', {x: x(b.start) + 10, y: y + 30, style: `font-size:13px;font-weight:600;fill:${['running', 'rejected'].includes(o) ? 'var(--ink)' : 'var(--bar-ink)'}`}, text)); }
  }
  out.push(svg('line', {x1: x(t), x2: x(t), y1: 4, y2: 204, stroke: 'var(--ink)', 'stroke-width': 1.5}));
  $('lanes').replaceChildren(...out);
}
function stop() { cancelAnimationFrame(playing); playing = 0; $('s-play').textContent = 'Play'; }
$('s-play').onclick = () => {
  if (playing) return stop();
  if (+$('s-time').value >= sim.end) $('s-time').value = 0;
  $('s-play').textContent = 'Pause'; let at = performance.now(), t = +$('s-time').value;
  const step = now => { t += (now - at) / 1000 * (calm.matches ? 4 : 1.5); at = now; $('s-time').value = t; show(); if (t >= sim.end) return stop(); playing = requestAnimationFrame(step); };
  playing = requestAnimationFrame(step);
};
$('s-time').oninput = () => { stop(); show(); };
document.querySelectorAll('.sim input').forEach(i => i.onchange = load);
addEventListener('page', show); addEventListener('resize', show); load();
