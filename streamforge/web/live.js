import {$, num, el, svg, api, sync, calm} from './ui.js';

let selected = null, followed = null, before = null;
const ghosts = new Map();                     // recently dead workers, kept visible for a while
const act = p => { $('error').textContent = ''; return p.then(tick).catch(e => $('error').textContent = e.message); };

// ---------- moving dots: one per task that really finished ----------
const canvas = $('flow'), dots = [];
function spawn(from, to, color, count, then) {
  if (calm.matches || !from || !to || document.hidden) return;
  for (let i = 0; i < Math.min(count, 8); i++) dots.push({from, to: Array.isArray(to) ? to[i % to.length] : to, color, start: performance.now() + i * 1000 / Math.min(count, 8), then});
  if (dots.length === Math.min(count, 8)) requestAnimationFrame(draw);
}
function draw(now) {
  const box = canvas.getBoundingClientRect(), dpr = devicePixelRatio || 1, g = canvas.getContext('2d'), css = getComputedStyle(document.documentElement);
  if (canvas.width !== Math.round(box.width * dpr) || canvas.height !== Math.round(box.height * dpr)) { canvas.width = Math.round(box.width * dpr); canvas.height = Math.round(box.height * dpr); }
  g.setTransform(dpr, 0, 0, dpr, 0, 0); g.clearRect(0, 0, box.width, box.height);
  for (let i = dots.length - 1; i >= 0; i--) {
    const d = dots[i], t = (now - d.start) / 900;
    if (t < 0) continue;
    if (t >= 1 || !d.from.isConnected || !d.to.isConnected) { dots.splice(i, 1); continue; }
    const a = d.from.getBoundingClientRect(), b = d.to.getBoundingClientRect(), e = t * t * (3 - 2 * t);
    const x1 = a.right - box.left, y1 = a.top + a.height / 2 - box.top, x2 = b.left - box.left, y2 = b.top + b.height / 2 - box.top;
    g.globalAlpha = Math.min(1, t * 6, (1 - t) * 6); g.fillStyle = css.getPropertyValue(d.color);
    g.beginPath(); g.arc(x1 + (x2 - x1) * t, y1 + (y2 - y1) * e, 5, 0, 7); g.fill();
  }
  if (dots.length) requestAnimationFrame(draw);
}

// ---------- pipeline ----------
const names = new Map();                      // short names: the lowest free number, Map 1, Map 2…
function nameOf(w) {
  if (!names.has(w.id)) { const kind = w.role === 'reduce' ? 'Reduce' : 'Map'; const used = new Set(names.values()); let n = 1; while (used.has(`${kind} ${n}`)) n++; names.set(w.id, `${kind} ${n}`); }
  return names.get(w.id);
}
const isSlow = w => w.alive && +w.slow > 0;
const frozen = new Map();                     // worker id -> when its freeze ends
function inject(id, command) {
  $('p-error').textContent = '';
  return api(`/api/workers/${encodeURIComponent(id)}/inject`, {command})
    .then(() => { if (command === 'freeze:6') frozen.set(id, Date.now() + 6500); return tick(); })
    .catch(e => $('p-error').textContent = `${names.get(id)}: ${e.message}`);
}
function makeWorker(w) {
  const name = nameOf(w), button = (text, title, run) => el('button', {type: 'button', title: `${title} ${name}`, onclick: run}, text);
  const slow = button('Slow', 'Slow down or restore', () => inject(w.id, slow.textContent === 'Slow' ? 'slow:8' : 'normal'));
  slow.className = 'b-slow';
  return el('div', {}, el('span', {className: 'who'}, el('strong', {}, name), el('small', {}, w.id)),
    el('span', {className: 'state'}), el('span', {className: 'n'}),
    el('span', {className: 'fail'}, button('Kill', 'Kill', () => inject(w.id, 'crash')), button('Freeze', 'Freeze for 6 s:', () => inject(w.id, 'freeze:6')), slow),
    el('span', {className: 'gone'}, 'Others take over'));
}
function updateWorker(e, w) {
  const state = !w.alive ? 'dead' : frozen.get(w.id) > Date.now() ? 'frozen' : isSlow(w) ? 'slow' : w.task || w.finished ? 'working' : 'idle';
  e.className = `worker ${state}`;
  e.querySelector('.state').textContent = state[0].toUpperCase() + state.slice(1);
  e.querySelector('.state').title = w.task ? `On ${w.task} (window/task)` : '';
  e.querySelector('.n').textContent = num(w.done);
  e.querySelector('.fail').hidden = !w.alive; e.querySelector('.gone').hidden = w.alive;
  e.querySelector('.b-slow').textContent = isSlow(w) ? 'Normal' : 'Slow';
}

function pipeline(s, rate) {
  const now = Date.now(), ids = new Set(s.workers.map(w => w.id));
  for (const w of before?.workers || []) if (!ids.has(w.id) && !ghosts.has(w.id)) ghosts.set(w.id, {...w, alive: false, task: '', until: now + 15000});
  for (const [id, g] of ghosts) if (ids.has(id) || g.until < now) { ghosts.delete(id); if (!ids.has(id)) names.delete(id); }
  const was = new Map((before?.workers || []).map(w => [w.id, +w.done]));
  for (const w of s.workers) w.finished = was.has(w.id) ? Math.max(0, w.done - was.get(w.id)) : 0;
  const all = [...s.workers, ...ghosts.values()].sort((a, b) => a.id < b.id ? -1 : 1);
  all.forEach(nameOf);
  all.sort((a, b) => nameOf(a).localeCompare(nameOf(b), 'en', {numeric: true}));
  const side = {maps: all.filter(w => w.role !== 'reduce'), reduces: all.filter(w => w.role === 'reduce')};
  for (const [box, list] of Object.entries(side)) {
    $(box + '-n').textContent = `${list.filter(w => w.alive).length} alive`;
    if (list.length || !$(box).querySelector('.worker')) $(box).querySelector('.empty')?.remove();
    sync($(box), list, w => w.id, makeWorker, updateWorker);
    const alone = !list.some(w => w.alive);
    for (const g of $(box).querySelectorAll('.gone')) g.textContent = alone ? 'None left, waiting' : 'Others take over';
    if (!list.length) $(box).replaceChildren(el('p', {className: 'empty'}, 'None running. Tasks wait here until one starts. The up command replaces lost workers after a few seconds. To add one yourself: ', el('code', {}, `python -m streamforge worker --role ${box === 'maps' ? 'map' : 'reduce'}`)));
  }
  const cards = id => [...$(id).querySelectorAll('.worker:not(.dead)')], reducers = cards('reduces');
  for (const w of s.workers) {
    const finished = w.finished, card = document.querySelector(`[data-key="${CSS.escape(w.id)}"]`);
    if (finished <= 0) continue;
    if (w.role === 'reduce') spawn(card, $('n-out'), '--dot-hot', finished);
    else { spawn($('n-in'), card, '--dot-cold', finished); spawn(card, reducers.length ? reducers : $('n-out'), '--dot-cold', finished); }
  }
  $('p-rate').textContent = rate === null ? '–' : num(Math.round(rate));
  $('p-leader').textContent = s.leader || 'No leader';
  $('p-leader-note').textContent = s.leader ? 'Coordinator in charge' : 'Input and recovery are paused';
  $('p-dups').textContent = num(s.jobs.reduce((a, j) => a + (+j.duplicates || 0), 0));
}

// ---------- jobs, results, events ----------
function makeJob(j) {
  const pick = () => { selected = j.id; tick(); };
  return el('div', {onclick: pick}, el('button', {type: 'button', className: 'pick'}, j.id),
    el('div', {className: 'meters'}, el('div', {className: 'meter cold'}, el('i')), el('div', {className: 'meter hot'}, el('i'))),
    el('span', {}, el('span', {className: 'dot'}), el('span', {className: 'word'})), el('div', {className: 'facts'}, el('span', {className: 'f'}), ' ',
      el('button', {type: 'button', className: 'end', onclick: e => { e.stopPropagation(); act(api(`/api/jobs/${encodeURIComponent(j.id)}/stop`, {})); }}, 'End input')));
}
// Which kind of worker does a running job need but not have?
function missing(j) {
  if (!j || j.status !== 'running' || !before) return '';
  const alive = role => before.workers.some(w => w.alive && (w.role === role || w.role === 'both'));
  const open = (a, b) => (+a || 0) < (+b || 0);
  return open(j.maps_done, j.maps_total) && !alive('map') ? 'map' : open(j.reduces_done, j.reduces_total) && !alive('reduce') ? 'reduce' : '';
}
function updateJob(e, j) {
  e.className = 'job' + (j.id === selected ? ' sel' : ''); e.querySelector('.pick').setAttribute('aria-pressed', j.id === selected);
  const [m, r] = e.querySelectorAll('.meter i'), pct = (a, b) => 100 * (a || 0) / (b || 1) + '%';
  m.style.width = pct(j.maps_done, j.maps_total); r.style.width = pct(j.reduces_done, j.reduces_total);
  m.parentNode.title = `Map: ${num(j.maps_done)} of ${num(j.maps_total)} tasks so far`; r.parentNode.title = `Reduce: ${num(j.reduces_done)} of ${num(j.reduces_total)} tasks so far`;
  const need = missing(j);
  e.querySelector('.dot').className = 'dot ' + (need ? 'warning' : {completed: 'good', failed: 'critical'}[j.status] || '');
  e.querySelector('.word').textContent = need ? 'waiting' : j.status;
  const secs = Math.max(0, (j.finished || Date.now() / 1000) - j.created);
  e.querySelector('.f').textContent = j.status === 'failed' ? j.error : (need ? `No ${need} worker is alive. ` : '') + `${num(j.records_done)} records, ${num(secs)} s, ${num(j.windows_done)} windows, ${num(j.retries)} retries, ${num(j.backup_wins)} of ${num(j.backups)} backups won`;
  e.querySelector('.end').hidden = j.status !== 'running' || j.ingest_done === '1';
}
async function results() {
  const id = selected;
  if (!id) { $('results').replaceChildren(el('p', {className: 'empty'}, 'Start a job and its running result appears here.')); return; }
  const d = await api(`/api/jobs/${encodeURIComponent(id)}/results`);
  if (id !== selected) return;
  $('res-title').textContent = `Result of ${id}`; $('p-keys').textContent = num(d.keys);
  const need = missing(before?.jobs.find(j => j.id === id));
  if (!d.keys) { $('results').replaceChildren(el('p', {className: 'empty'}, need ? `Waiting: no ${need} worker is alive. The job continues as soon as one starts.` : 'The first window has not finished yet.')); return; }
  $('results').querySelector('.empty')?.remove();
  sync($('results'), d.groups, g => 'g' + g.name, g => el('div', {}, el('h3', {hidden: !g.name}, g.name), el('div', {className: 'bars'})), (e, g) => {
    const max = Math.max(...g.rows.map(r => r.value), 1e-9);
    sync(e.lastChild, g.rows, r => r.key, r => el('div', {className: 'bar'}, el('span', {title: r.key}, r.key), el('div', {}, el('i'), el('span'))), (b, r) => {
      b.querySelector('i').style.width = 72 * Math.max(0, r.value) / max + '%'; b.lastChild.lastChild.textContent = num(r.value); });
  });
}

// ---------- charts ----------
const niceMax = v => { if (v <= 4) return 4; const p = 10 ** Math.floor(Math.log10(v)); return [1, 2, 4, 5, 10].map(m => m * p).find(m => m >= v); };
function lines(root, series, times) {
  const W = root.clientWidth, H = 170, L = 52, R = 8, B = 22, T = 8, end = Date.now() / 1000, span = 120;
  if (!W) return;
  const keep = times.map((_, i) => i).filter(i => times[i] > end - span), max = niceMax(Math.max(0, ...series.flatMap(s => keep.map(i => s.values[i]))));
  const x = t => L + (W - L - R) * (1 - (end - t) / span), y = v => T + (H - T - B) * (1 - v / max), out = [];
  for (const f of [0, .5, 1]) out.push(svg('line', {x1: L, x2: W - R, y1: y(max * f), y2: y(max * f), stroke: f ? 'var(--grid)' : 'var(--axis)'}), svg('text', {x: L - 7, y: y(max * f) + 4, 'text-anchor': 'end'}, num(max * f)));
  out.push(svg('text', {x: L, y: H - 4}, '2 min ago'), svg('text', {x: W - R, y: H - 4, 'text-anchor': 'end'}, 'now'));
  for (const s of series) out.push(svg('path', {d: keep.map((i, n) => `${n ? 'L' : 'M'}${x(times[i])},${y(s.values[i])}`).join(''), fill: 'none', stroke: s.color, 'stroke-width': 2, 'stroke-linejoin': 'round', 'stroke-linecap': 'round'}));
  const cross = svg('line', {y1: T, y2: H - B, stroke: 'var(--axis)', visibility: 'hidden'}); out.push(cross); root.replaceChildren(...out);
  root.onmousemove = e => {
    if (!keep.length) return;
    const px = e.clientX - root.getBoundingClientRect().left, i = keep.reduce((a, b) => Math.abs(x(times[b]) - px) < Math.abs(x(times[a]) - px) ? b : a), tip = $('tip');
    cross.setAttribute('x1', x(times[i])); cross.setAttribute('x2', x(times[i])); cross.setAttribute('visibility', 'visible');
    tip.hidden = false; tip.textContent = [new Date(times[i] * 1000).toLocaleTimeString(), ...series.map(s => `${s.name}: ${num(s.values[i])}`)].join('\n');
    tip.style.left = Math.min(e.clientX + 12, innerWidth - 170) + 'px'; tip.style.top = e.clientY + 12 + 'px';
  };
  root.onmouseleave = () => { $('tip').hidden = true; cross.setAttribute('visibility', 'hidden'); };
}

// ---------- refresh ----------
let busy = false;
async function tick() {
  if (busy) return; busy = true;
  try {
    const s = await api('/api/state'), smp = s.samples;
    if (s.jobs[0] && s.jobs[0].id !== followed) selected = followed = s.jobs[0].id;      // follow the newest job
    if (selected && !s.jobs.some(j => j.id === selected)) selected = null;
    const rates = smp.slice(1).map((p, i) => Math.max(0, (p.records - smp[i].records) / (p.t - smp[i].t)));
    const fresh = rates.length && Date.now() / 1000 - smp.at(-1).t < 5;
    const live = s.workers.filter(w => w.alive).length;
    $('status').textContent = `${live} worker${live === 1 ? '' : 's'} alive, ${s.deaths} failure${s.deaths === 1 ? '' : 's'} so far`;
    pipeline(s, fresh ? rates.at(-1) : null); before = s;
    if (s.jobs.length) { $('jobs').querySelector('.empty')?.remove(); sync($('jobs'), s.jobs, j => j.id, makeJob, updateJob); }
    else $('jobs').replaceChildren(el('p', {className: 'empty'}, 'No jobs yet. Start one to see the pipeline move.'));
    $('events').replaceChildren(...s.events.map(e => el('li', {}, el('span', {className: 'dot ' + e.level}), el('time', {}, new Date(e.t * 1000).toLocaleTimeString('en-GB')), el('span', {}, e.text))));
    lines($('rate'), [{name: 'Records per second', color: 'var(--cold)', values: rates}], smp.slice(1).map(p => p.t));
    lines($('queue'), [{name: 'Map', color: 'var(--cold)', values: smp.map(p => p.map)}, {name: 'Reduce', color: 'var(--hot)', values: smp.map(p => p.reduce)}], smp.map(p => p.t));
    await results();
  } catch (e) { $('status').textContent = 'Not connected: ' + e.message; }
  busy = false;
}

const showInput = () => document.querySelectorAll('[data-for]').forEach(e => e.hidden = e.dataset.for !== $('f-type').value);
$('f-type').onchange = showInput; showInput();
$('form').onsubmit = e => {
  e.preventDefault();
  const type = $('f-type').value, source = type === 'generator' ? {type, count: +$('f-count').value, rate: +$('f-rate').value} : type === 'file' ? {type, path: $('f-path').value} : {type, name: $('f-name').value};
  act(api('/api/jobs', {job: $('f-job').value, source, partitions: +$('f-parts').value}));
};
api('/api/options').then(o => $('f-path').replaceChildren(...o.files.map(f => el('option', {}, f)))).catch(e => $('error').textContent = e.message);

// ---------- pages and theme ----------
function route() {
  const page = location.hash === '#algorithms' ? 'algorithms' : 'live';
  for (const id of ['live', 'algorithms']) { $(id).hidden = id !== page; const a = document.querySelector(`nav a[href="#${id}"]`); id === page ? a.setAttribute('aria-current', 'page') : a.removeAttribute('aria-current'); }
  scrollTo(0, 0); dispatchEvent(new Event('page'));
}
addEventListener('hashchange', route); route();
$('theme').onclick = () => {
  const root = document.documentElement, dark = getComputedStyle(root).colorScheme === 'dark';
  root.dataset.theme = dark ? 'light' : 'dark'; localStorage.setItem('theme', root.dataset.theme);
};
tick(); setInterval(() => { if (!document.hidden && !$('live').hidden) tick(); }, 1000);
