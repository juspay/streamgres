// The second panel. Scrolling marks each block of plumbing as deleted and folds
// it away; the live result rises into the room this leaves, the panel closes up,
// and the Streamgres code slides in around the query that was kept, one tab per
// way to use it. Every step follows the scroll, so it runs backwards too. Without
// motion it is a plain diff with the new code underneath.

import { Board } from './flaps';
import { fullRow, seedFlights, timetable } from './flights';

const HEADER = 64;
// How far through the scroll the plumbing is gone, and the new code is in.
const GONE = 0.7;
const IN = 0.88;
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
	let kept = false;

	const tabs = [...after.querySelectorAll<HTMLButtonElement>('[role=tab]')];
	const chosen = () => tabs.find((tab) => tab.getAttribute('aria-selected') === 'true')!;
	const code = () => [...document.getElementById(chosen().getAttribute('aria-controls')!)!.querySelectorAll('.ln')];
	const name = () => (file.textContent = kept || !motion.matches ? chosen().dataset.file! : 'flights.ts');
	const gain = () => added.set(0, digits('+', code().filter((l) => l.classList.contains('add')).length), { spins: 0 });
	const choose = (tab: HTMLButtonElement) => {
		for (const t of tabs) {
			t.setAttribute('aria-selected', String(t === tab));
			t.tabIndex = t === tab ? 0 : -1;
			document.getElementById(t.getAttribute('aria-controls')!)!.hidden = t !== tab;
		}
		name();
		gain();
		measure();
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
		scrollTo({ top: scrollY + box.top - HEADER + (box.height - innerHeight + HEADER) * 0.94, behavior: 'instant' });
	};
	after.addEventListener('focusin', reach);
	copy.addEventListener('focus', reach);
	gain();

	// Writes a number to a style only when it changed, so a still block costs nothing.
	const last = new Map<HTMLElement, Record<string, string>>();
	const put = (el: HTMLElement, key: string, value: string) => {
		const seen = last.get(el) ?? {};
		if (seen[key] === value) return;
		seen[key] = value;
		last.set(el, seen);
		el.style.setProperty(key, value);
	};
	const fade = (el: HTMLElement, value: number) => put(el, 'opacity', between(value, 0, 1).toFixed(3));
	const shift = (el: HTMLElement, y: number) => put(el, 'transform', `translateY(${y.toFixed(1)}px)`);

	// Sizes that depend on the window or the tab: how tall the finished panel is,
	// how far below it the result starts, and where the kept query ends up.
	const editor = section.querySelector<HTMLElement>('.editor')!;
	const result = after.querySelector<HTMLElement>('.res')!;
	const fresh = [after.querySelector<HTMLElement>('.new')!, copy, ...section.querySelectorAll<HTMLElement>('.gain, .cut-next')];
	const old = section.querySelector<HTMLElement>('.cut-text > p:not(.cut-next)')!;
	let spare = 0;
	let drop = 0;
	let slide = 0;
	let indent = 0; // the query sits further right inside the new code
	const measure = () => {
		if (!motion.matches) return;
		const end = after.offsetTop + after.offsetHeight;
		put(editor, 'min-height', `${end}px`);
		const height = editor.offsetHeight;
		spare = Math.max(0, height - end);
		drop = Math.max(0, height - after.offsetTop - result.offsetTop);
		const place = after.querySelector<HTMLElement>('.way:not([hidden]) .same');
		const from = line.offsetTop + line.offsetHeight / 2;
		let to = from;
		indent = 0;
		if (place) {
			const a = after.getBoundingClientRect();
			const b = place.getBoundingClientRect();
			to = after.offsetTop + b.top - a.top + b.height / 2;
			const query = document.createRange();
			const words = place.querySelector('.st')!.firstChild!;
			query.setStart(words, 1);
			query.setEnd(words, 2);
			indent = query.getBoundingClientRect().left - a.left - parseFloat(getComputedStyle(line).paddingLeft);
		}
		slide = to - from;
	};

	const draw = (p: number) => {
		const share = (GONE - 0.03) / cuts.length;
		let gone = 0;
		let up = 0; // lines folded away above this block
		cuts.forEach((cut, i) => {
			const from = 0.03 + i * share;
			const mark = between(p, from, from + share * 0.55);
			const fold = between(p, from + share * 0.45, from + share);
			put(cut, '--mark', mark.toFixed(3));
			put(cut, '--fold', fold.toFixed(3));
			put(cut, '--up', up.toFixed(3));
			up += fold * cut.childElementCount;
			gone += mark / cuts.length;
		});
		const left = 1 - up / all;
		put(editor, 'clip-path', `inset(0 0 ${(spare * (1 - left)).toFixed(1)}px round 5px)`);
		shift(editor, (spare * (1 - left)) / 2);
		shift(result, drop * left);
		const come = between(p, GONE, IN);
		for (const el of fresh) fade(el, come * 2 - 1);
		fade(old, 1 - come * 2.5);
		put(line, 'transform', `translateY(${(slide * come).toFixed(1)}px)`);
		put(line, 'text-indent', `${(indent * come).toFixed(1)}px`);
		const lands = slide !== 0;
		if (lands) put(line, 'clip-path', `inset(${(9 * come).toFixed(1)}px 0)`); // to one line's height
		else put(line, 'clip-path', 'none');
		fade(line, come === 1 ? 0 : lands ? 1 : 1 - come * 2);
		section.classList.toggle('landed', come === 1);
		removed.set(0, digits('−', Math.round(gone * total)), { spins: 0 });
		if (come > 0.5 === kept) return;
		kept = !kept;
		section.classList.toggle('kept', kept);
		name();
	};

	// The drawing glides to where the scroll is, so a mouse wheel's steps don't show.
	const all = cuts.reduce((sum, cut) => sum + cut.childElementCount, 0);
	let at = -1;
	let before = 0;
	let running = false;
	const frame = (now: number) => {
		const box = section.getBoundingClientRect();
		const want = between(HEADER - box.top, 0, box.height - (innerHeight - HEADER));
		const gap = want - at;
		at = at < 0 || Math.abs(gap) < 0.0008 ? want : at + gap * (1 - Math.exp(-Math.min(now - before, 50) / 70));
		before = now;
		draw(at);
		running = at !== want && motion.matches;
		if (running) requestAnimationFrame(frame);
	};
	const queue = () => {
		if (running || !motion.matches) return;
		running = true;
		before = performance.now();
		requestAnimationFrame(frame);
	};
	const mode = () => {
		section.classList.toggle('scrolly', motion.matches);
		if (motion.matches) {
			at = -1;
			measure();
			queue();
			return;
		}
		section.classList.remove('kept');
		kept = false;
		name();
		removed.set(0, digits('−', total), { spins: 0 });
		for (const el of last.keys()) el.removeAttribute('style');
		cuts.forEach((cut) => cut.style.setProperty('--n', String(cut.childElementCount)));
		last.clear();
	};
	mode();
	motion.addEventListener('change', mode);
	addEventListener('scroll', queue, { passive: true });
	new ResizeObserver(() => {
		measure();
		queue();
	}).observe(after);
	addEventListener('resize', () => {
		measure();
		queue();
	});

	// The result, and one flight changing in it while it is the only thing left.
	const flights = seedFlights();
	const changes = timetable();
	let turn = 0;
	setInterval(() => {
		const box = root.getBoundingClientRect();
		if (document.hidden || box.top > innerHeight || box.bottom < 0) return;
		turn = (turn + 3) % flights.length;
		Object.assign(flights[turn], changes.take(turn));
		board.set(turn, fullRow(flights[turn]));
	}, 2200);
}
