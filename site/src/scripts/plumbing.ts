// The second panel: scrolling marks each block of plumbing as deleted, folds it
// away, and then writes in the Streamgres code that replaces it, one tab per way
// to use it, over the live result. Without motion it is a plain diff with the
// new code underneath.

import { pulse } from './field';
import { el, flash, icon, LABEL, seedTickets, setStatus, setWho, STATUSES } from './tickets';

const HEADER = 64;
const DONE = 0.68; // how far through the scroll the new code is written in
const SHOWN = 5; // tickets in the result
const between = (value: number, from: number, to: number) => Math.min(1, Math.max(0, (value - from) / (to - from)));

export function startPlumbing() {
	const section = document.getElementById('replaces');
	const count = document.getElementById('cut-count');
	const root = document.getElementById('cut-rows');
	const after = document.getElementById('after');
	const file = document.getElementById('cut-file');
	const line = section?.querySelector<HTMLElement>('.kept-line');
	if (!section || !count || !root || !after || !file || !line) return;
	const cuts = [...section.querySelectorAll<HTMLElement>('.cut')];
	const total = Number(section.dataset.lines);
	const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;
	const motion = matchMedia('(prefers-reduced-motion: no-preference) and (min-height: 560px)');
	let queued = false;
	let kept = false;

	const tabs = [...after.querySelectorAll<HTMLButtonElement>('[role=tab]')];
	const chosen = () => tabs.find((tab) => tab.getAttribute('aria-selected') === 'true')!;
	const code = () => [...document.getElementById(chosen().getAttribute('aria-controls')!)!.querySelectorAll('.ln')];
	const name = () => (file.textContent = kept || !motion.matches ? chosen().dataset.file! : 'tickets.ts');
	const gain = () => (document.getElementById('way-lines')!.textContent = `+${code().filter((l) => l.classList.contains('add')).length}`);
	const choose = (tab: HTMLButtonElement) => {
		for (const t of tabs) {
			t.setAttribute('aria-selected', String(t === tab));
			t.tabIndex = t === tab ? 0 : -1;
			document.getElementById(t.getAttribute('aria-controls')!)!.hidden = t !== tab;
		}
		name();
		gain();
	};
	tabs.forEach((tab, i) => {
		tab.addEventListener('click', () => choose(tab));
		tab.addEventListener('keydown', (event) => {
			const to = { ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: tabs.length - 1 }[event.key];
			if (to === undefined) return;
			event.preventDefault();
			const next = tabs[(to + tabs.length) % tabs.length];
			choose(next);
			next.focus({ preventScroll: true });
		});
	});
	const copy = document.getElementById('way-copy')!;
	copy.addEventListener('click', async () => {
		try {
			await navigator.clipboard.writeText(code().map((l) => l.textContent!.trimEnd()).join('\n'));
			copy.textContent = 'Copied';
		} catch {
			copy.textContent = 'Select to copy';
		}
		setTimeout(() => (copy.textContent = 'Copy'), 1600);
	});
	// Reaching the new code by keyboard before scrolling to it brings it in.
	const reach = () => {
		if (!motion.matches || kept) return;
		const box = section.getBoundingClientRect();
		scrollTo({ top: scrollY + box.top - HEADER + (box.height - innerHeight + HEADER) * (DONE + 0.12), behavior: 'instant' });
	};
	after.addEventListener('focusin', reach);
	copy.addEventListener('focus', reach);
	gain();

	const draw = () => {
		queued = false;
		if (!motion.matches) return;
		const box = section.getBoundingClientRect();
		const p = between(HEADER - box.top, 0, box.height - (innerHeight - HEADER));
		const share = 0.6 / cuts.length;
		let gone = 0;
		let up = 0; // lines folded away above this block
		cuts.forEach((cut, i) => {
			const from = 0.05 + i * share;
			const mark = between(p, from, from + share * 0.5);
			cut.style.setProperty('--mark', mark.toFixed(3));
			const fold = between(p, from + share * 0.55, from + share);
			cut.style.setProperty('--fold', fold.toFixed(3));
			cut.style.setProperty('--up', up.toFixed(3));
			up += fold * cut.childElementCount;
			gone += mark / cuts.length;
		});
		const lines = Math.round(gone * total);
		count.textContent = lines ? `−${lines}` : '0';
		const now = p > DONE;
		if (now === kept) return;
		kept = now;
		if (kept) pulse();
		// The query that was kept slides to its place in the new code.
		const place = after.querySelector<HTMLElement>('.way:not([hidden]) .same');
		const slide = place ? place.getBoundingClientRect().top - line.getBoundingClientRect().top : 0;
		if (kept) line.style.setProperty('--slide', `${slide}px`);
		section.classList.add('moving');
		section.classList.toggle('kept', kept);
		name();
	};
	const queue = () => {
		if (queued) return;
		queued = true;
		requestAnimationFrame(draw);
	};
	const mode = () => {
		section.classList.toggle('scrolly', motion.matches);
		if (!motion.matches) {
			section.classList.remove('kept');
			kept = false;
			name();
			count.textContent = `−${total}`;
			cuts.forEach((cut) => {
				cut.style.removeProperty('--mark');
				cut.style.removeProperty('--fold');
				cut.style.removeProperty('--up');
			});
		}
		draw();
	};
	mode();
	motion.addEventListener('change', mode);
	addEventListener('scroll', queue, { passive: true });
	addEventListener('resize', queue);

	// The result, and one ticket changing in it while it is the only thing left.
	const tickets = seedTickets().slice(0, SHOWN);
	const rows = tickets.map((t) => {
		const row = el('li', '');
		const status = el('span', 'res-status');
		status.append(icon('st-ic', 's-open'), el('span', ''));
		row.append(el('span', 'num', `SUP-${t.id}`), el('b', '', t.title), el('span', 'tag', t.area), status, el('span', 'who'));
		row.querySelector('.tag')!.setAttribute('data-area', t.area);
		setWho(row, t.who);
		root.append(row);
		return row;
	});
	const paint = (i: number) => {
		setStatus(rows[i], tickets[i].status);
		rows[i].querySelector('.res-status span')!.textContent = LABEL[tickets[i].status];
	};
	tickets.forEach((_, i) => paint(i));
	if (reduced) return;
	let turn = 0;
	setInterval(() => {
		if (!kept || document.hidden) return;
		turn = (turn + 2) % tickets.length;
		const t = tickets[turn];
		t.status = STATUSES[(STATUSES.indexOf(t.status) + 1) % 3];
		paint(turn);
		flash(rows[turn]);
	}, 1500);
}
