// The breakable window: `ORDER BY id DESC LIMIT 5` over open tickets, kept
// the way the engine keeps it. The first read asks for twice the limit; the
// extra rows wait in a buffer. Closing a visible ticket moves the next one up
// from the buffer with no database read; only when the buffer is empty does
// the window read from PostgreSQL again.

import { TITLES } from './stream';

type Row = { id: number; title: string; team: number };
const LIMIT = 5;
const CAP = LIMIT * 2;

export function startWindow() {
	const list = document.getElementById('win-rows');
	const log = document.getElementById('win-log');
	const readsOut = document.getElementById('win-reads');
	const bufOut = document.getElementById('win-buffered');
	if (!list || !log) return;

	const make = (id: number): Row => ({
		id,
		title: TITLES[(id * 7) % TITLES.length],
		team: 1 + (id % 3),
	});
	let nextId = 61;
	let storage: Row[] = Array.from({ length: 60 }, (_, i) => make(60 - i));
	let held: Row[] = [];
	let reads = 0;
	let buffered = 0;
	let seen = new Set<number>();

	const note = (cls: string, text: string) => {
		const d = document.createElement('div');
		d.className = cls;
		d.textContent = text;
		log.prepend(d);
		while (log.children.length > 4) log.lastElementChild?.remove();
	};

	const refill = () => {
		const want = CAP - held.length;
		const got = storage.slice(0, want);
		storage = storage.slice(want);
		held = [...held, ...got];
		reads += 1;
		if (readsOut) readsOut.textContent = String(reads);
		if (got.length) note('r', `read ${got.length} rows from PostgreSQL to refill the buffer`);
	};

	const render = () => {
		const visible = held.slice(0, LIMIT);
		const buffer = held.slice(LIMIT);
		const fresh = new Set(visible.map((r) => r.id).filter((id) => !seen.has(id)));
		list.innerHTML = '';
		for (const r of visible) {
			const li = document.createElement('li');
			li.className = `live${fresh.has(r.id) ? ' enter' : ''}`;
			li.tabIndex = 0;
			li.setAttribute('role', 'button');
			li.setAttribute('aria-label', `Close ticket ${r.id}`);
			li.innerHTML = `<span>#${r.id}</span><span>${r.title}</span><span>team ${r.team}</span><span class="close">close <b aria-hidden="true">×</b></span>`;
			li.addEventListener('click', () => close(r.id));
			li.addEventListener('keydown', (e) => {
				if (e.key === 'Enter' || e.key === ' ') {
					e.preventDefault();
					close(r.id);
				}
			});
			list.appendChild(li);
		}
		const sep = document.createElement('li');
		sep.className = 'sep';
		sep.textContent = `buffer · ${buffer.length} rows held in memory, not sent`;
		list.appendChild(sep);
		for (const r of buffer) {
			const li = document.createElement('li');
			li.className = 'buf';
			li.innerHTML = `<span>#${r.id}</span><span>${r.title}</span><span>team ${r.team}</span><span></span>`;
			list.appendChild(li);
		}
		const frontier = document.createElement('li');
		frontier.className = 'sep frontier';
		frontier.textContent = 'frontier · older tickets are still in PostgreSQL';
		list.appendChild(frontier);
		seen = new Set(visible.map((r) => r.id));
	};

	const close = (id: number) => {
		const at = held.findIndex((r) => r.id === id);
		if (at < 0 || at >= LIMIT) return;
		held.splice(at, 1);
		note('d', `− #${id} closed, left the window`);
		if (held.length >= LIMIT) {
			const moved = held[LIMIT - 1];
			buffered += 1;
			if (bufOut) {
				bufOut.textContent = String(buffered);
				const cell = bufOut.parentElement;
				cell?.classList.remove('flash');
				void cell?.offsetWidth;
				cell?.classList.add('flash');
			}
			note('a',`+ #${moved.id} moved up from the buffer, no database read`);
		}
		if (held.length <= LIMIT) refill();
		render();
	};

	const insert = () => {
		const r = make(nextId++);
		held.unshift(r);
		note('a', `+ #${r.id} inserted, entered the window`);
		const pushed = held[LIMIT];
		if (pushed) note('', `#${pushed.id} slid into the buffer`);
		if (held.length > CAP) {
			const evicted = held.pop()!;
			storage.unshift(evicted);
		}
		render();
	};

	refill();
	render();
	log.innerHTML = '';
	note('r', `read ${CAP} rows: ${LIMIT} for the window, ${LIMIT} for the buffer`);
	setInterval(() => {
		if (!document.hidden) insert();
	}, 7000);
}
