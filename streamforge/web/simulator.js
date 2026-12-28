// A small model of the coordinator's rules. Nine tasks, three workers, one second per task.
export const TTL = 3, LIMIT = 2, TASKS = 9, RECORDS = 100;

export function simulate({fault, atomic, backups}) {
  const workers = ['A', 'B', 'C'].map(id => ({id, copy: null, taken: 0, silentFrom: null, silentTo: null, dead: false, declared: false}));
  const queue = Array.from({length: TASKS}, (_, i) => ({task: i + 1, kind: 'first'}));
  const pending = new Set(), done = new Set(), saved = new Map(), backedUp = new Set(), bars = [], events = [];
  let finish = null;
  const log = (t, level, text) => events.push({t, level, text});

  function complete(w, t) {
    const c = w.copy, name = `task ${c.task}`; w.copy = null; c.end = t;
    if (fault === 'crash' && w.id === 'A' && w.taken === 2) {
      w.dead = true; w.silentFrom = t; w.silentTo = Infinity; c.outcome = 'crash';
      if (!atomic) { saved.set(c.task, 1); log(t, 'critical', `A saves ${name}, then crashes before acknowledging it`); }
      else log(t, 'critical', `A crashes before committing ${name}. Nothing was saved`);
      return;                                   // the task stays pending
    }
    pending.delete(c);
    if (atomic && done.has(c.task)) { c.outcome = 'rejected'; log(t, 'info', `${w.id} tries to commit ${name} late. Rejected as a duplicate`); return; }
    const times = (saved.get(c.task) || 0) + 1; saved.set(c.task, times); done.add(c.task);
    c.outcome = times > 1 ? 'double' : 'counted';
    if (times > 1) log(t, 'critical', `${w.id} saves ${name} again. Its records are counted twice`);
    else if (c.kind !== 'first') log(t, 'good', `${w.id} commits ${name} and rescues it`);
    if (done.size === TASKS && finish === null) { finish = t; log(t, 'good', 'All nine tasks are done, so reduce can start'); }
  }

  for (let tick = 0; tick <= 300; tick++) {
    const t = tick / 10;
    for (const w of workers) if (w.copy && t >= w.copy.due) complete(w, t);
    for (const w of workers) {                  // failure detector
      if (w.silentFrom === null || w.declared || t < w.silentFrom + TTL || t >= w.silentTo) continue;
      w.declared = true; log(t, 'warning', `${w.id} has been silent for ${TTL} s and is declared dead`);
      for (const c of [...pending]) if (c.worker === w.id) {
        pending.delete(c);
        if (!done.has(c.task)) { queue.push({task: c.task, kind: 'retry'}); log(t, 'warning', `Task ${c.task} is queued again`); }
      }
    }
    for (let i = queue.length; i--;) if (done.has(queue[i].task)) queue.splice(i, 1);
    const free = w => !w.copy && !w.dead && !(w.silentFrom !== null && t < w.silentTo);
    if (backups && !queue.length && workers.some(free)) for (const c of pending) if (t - c.start > LIMIT && !backedUp.has(c.task) && !done.has(c.task)) {
      backedUp.add(c.task); queue.push({task: c.task, kind: 'backup'}); log(t, 'warning', `Task ${c.task} has run for over ${LIMIT} s on ${c.worker}, so a backup copy starts`);
    }
    for (const w of workers) if (free(w) && queue.length) {
      const c = {...queue.shift(), worker: w.id, start: t, due: t + 1, end: null, outcome: null}; w.taken++;
      if (w.id === 'A' && w.taken === 2 && fault === 'slow') { c.due = t + 8; log(t, 'warning', `A turns slow on task ${c.task}`); }
      if (w.id === 'A' && w.taken === 2 && fault === 'freeze') { w.silentFrom = t + .5; w.silentTo = t + 6.5; c.due = t + 7; log(t + .5, 'critical', `A freezes while holding task ${c.task}`); }
      c.due = Math.round(c.due * 10) / 10; w.copy = c; pending.add(c); bars.push(c);
    }
    if (done.size === TASKS && workers.every(w => !w.copy)) break;
  }
  const count = t => bars.reduce((n, b) => n + (b.end <= t && (['counted', 'double'].includes(b.outcome) || (b.outcome === 'crash' && !atomic)) ? RECORDS : 0), 0);
  events.sort((a, b) => a.t - b.t);
  return {bars, events, finish, end: Math.max(...bars.map(b => b.end)), count, expected: TASKS * RECORDS};
}
