// The second panel: scrolling marks each block of plumbing as deleted, folds it
// away, and then writes in the Streamgres code that replaces it, one tab per way
// to use it, over the live result. Without motion it is a plain diff with the
// new code underneath.

import { Board } from './flaps';
import { fullRow, next, seedTickets } from './tickets';

const HEADER = 64;
const DONE = 0.68; // how far through the scroll the new code is written in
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
	const board = new Board(root);
	const removed = new Board(count);
	const added = new Board(document.getElementById('way-lines')!);
	const digits = (sign: string, n: number) => [(n ? sign + n : '0').padStart(3)];
	const motion = matchMedia('(prefers-reduced-motion: no-preference) and (min-height: 560px)');
	let queued = false;
	let kept = false;

	const tabs = [...after.querySelectorAll<HTMLButtonElement>('[role=tab]')];
	const chosen = () => tabs.find((tab) => tab.getAttribute('aria-selected') === 'true')!;
	const code = () => [...document.getElementById(chosen().getAttribute('aria-controls')!)!.querySelectorAll('.ln')];
	const name = () => (file.textContent = kept || !motion.matches ? chosen().dataset.file! : 'tickets.ts');
	const gain = () => added.set(0, digits('+', code().filter((l) => l.classList.contains('add')).length), { spins: 0 });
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
			const target = tabs[(to + tabs.length) % tabs.length];
			choose(target);
			target.focus({ preventScroll: true });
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
		removed.set(0, digits('−', lines), { spins: 0 });
		const now = p > DONE;
		if (now === kept) return;
		kept = now;
		if (kept) board.fill();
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
			removed.set(0, digits('−', total), { spins: 0 });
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
	let turn = 0;
	setInterval(() => {
		if (!kept || document.hidden) return;
		turn = (turn + 3) % tickets.length;
		const t = tickets[turn];
		t.status = next(t.status);
		t.changed = new Date().toTimeString().slice(0, 8);
		board.set(turn, fullRow(t));
	}, 2200);
}
