// The second panel: scrolling marks each block of plumbing as deleted, folds it
// away, and leaves the query with its live result. Without motion it is a plain
// diff with the result underneath.

import { pulse } from './field';
import { el, flash, icon, LABEL, seedTickets, setStatus, setWho, STATUSES } from './tickets';

const HEADER = 64;
const between = (value: number, from: number, to: number) => Math.min(1, Math.max(0, (value - from) / (to - from)));

export function startPlumbing() {
	const section = document.getElementById('replaces');
	const count = document.getElementById('cut-count');
	const root = document.getElementById('cut-rows');
	if (!section || !count || !root) return;
	const cuts = [...section.querySelectorAll<HTMLElement>('.cut')];
	const total = Number(section.dataset.lines);
	const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;
	const motion = matchMedia('(prefers-reduced-motion: no-preference) and (min-height: 560px)');
	let queued = false;
	let kept = false;

	const draw = () => {
		queued = false;
		if (!motion.matches) return;
		const box = section.getBoundingClientRect();
		const p = between(HEADER - box.top, 0, box.height - (innerHeight - HEADER));
		const share = 0.76 / cuts.length;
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
		const now = p > 0.82;
		if (now && !kept) pulse();
		kept = now;
		section.classList.toggle('kept', kept);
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
	const tickets = seedTickets();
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
		turn = (turn + 3) % tickets.length;
		const t = tickets[turn];
		t.status = STATUSES[(STATUSES.indexOf(t.status) + 1) % 3];
		paint(turn);
		flash(rows[turn]);
	}, 1500);
}
