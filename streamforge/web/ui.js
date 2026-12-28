export const $ = id => document.getElementById(id);
export const num = v => (+v || 0).toLocaleString('en-US', {maximumFractionDigits: 1});
// Text always goes in as text, so keys taken from user data cannot inject markup.
export function el(tag, props = {}, ...kids) { const e = Object.assign(document.createElement(tag), props); e.append(...kids); return e; }
export function svg(tag, attrs, text) {
  const e = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const k in attrs) e.setAttribute(k, attrs[k]);
  if (text !== undefined) e.textContent = text;
  return e;
}
export async function api(path, body) {
  const r = await fetch(path, body === undefined ? {} : {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
  const d = await r.json().catch(() => ({detail: `Server error ${r.status}`}));
  if (!r.ok) throw Error(typeof d.detail === 'string' ? d.detail : d.detail.map(x => `${x.loc.at(-1)}: ${x.msg}`).join('; '));
  return d;
}
// Keep one element per item between updates, so focus and animations survive the refresh.
export function sync(box, items, key, make, update) {
  const old = new Map([...box.children].map(c => [c.dataset.key, c]));
  items.forEach((item, i) => {
    const k = String(key(item));
    let e = old.get(k);
    if (!e) { e = make(item); e.dataset.key = k; }
    old.delete(k); update(e, item);
    if (box.children[i] !== e) box.insertBefore(e, box.children[i] || null);
  });
  old.forEach(e => e.remove());
}
export const calm = matchMedia('(prefers-reduced-motion: reduce)');
