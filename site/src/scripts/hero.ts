// The hero: one board of flights, and the phone of someone on flight 214. A
// write turns only the letters it changes. When it is their flight, it also runs
// down the wire to the phone. A simulation: it all lives in the page.

import { Board } from './flaps';
import { MINE, row, seedFlights, sentence, timetable, type Change, type Flight } from './flights';

const EVERY = 3400;
const TRAVEL = 480; // down the wire
const TOAST = 2600;
// Which row changes next when the page plays by itself: the phone's, then another.
const ORDER = [MINE, 3, MINE, 4, MINE, 0];
const clock = (at: Date) => at.toTimeString().slice(0, 5);

export function startHero() {
	const find = (id: string) => document.getElementById(id);
	const root = find('board');
	const phone = find('phone');
	const toast = find('toast');
	const wire = find('wire');
	const sql = find('hero-sql');
	const pause = find('hero-pause');
	if (!root || !phone || !toast || !wire || !sql || !pause) return;

	const still = matchMedia('(prefers-reduced-motion: reduce)');
	const board = new Board(root);
	const flights = seedFlights();
	const changes = timetable();
	const label = (f: Flight, i: number) => {
		const next = changes.peek(i);
		return `${f.departs}, flight ${f.id} to ${f.to}, gate ${f.gate}, ${f.status}. Change to ${next.gate ? `gate ${next.gate}` : next.status}`;
	};

	// The page was built earlier: these flights leave in the visitor's next hours.
	const five = 5 * 60_000;
	const first = Math.ceil(Date.now() / five) * five;
	const minutes = [15, 20, 30, 40, 45, 55];
	flights.forEach((f, i) => {
		f.departs = clock(new Date(first + minutes[i] * 60_000));
		board.set(i, row(f), { spins: 0 }, label(f, i));
	});
	const mine = flights[MINE];
	const values = { departs: phone.querySelector('[data-departs]')!, gate: phone.querySelector('[data-gate]')!, status: phone.querySelector('[data-status]')! };
	values.departs.textContent = mine.departs;
	board.fill();

	const restart = (el: HTMLElement, name: string) => {
		el.classList.remove(name);
		void el.offsetWidth;
		el.classList.add(name);
	};
	let leave = 0;
	const arrive = (change: Change) => {
		values.gate.textContent = mine.gate;
		values.status.textContent = sentence(mine.status);
		for (const [key, el] of Object.entries(values)) el.classList.toggle('hot', key in change);
		const news = change.gate ? `Gate changed to ${change.gate}` : change.status === 'on time' ? 'Back on time' : `Now ${change.status}`;
		toast.querySelector('b')!.textContent = news;
		toast.classList.add('in');
		restart(phone, 'buzz');
		clearTimeout(leave);
		leave = window.setTimeout(() => toast.classList.remove('in'), TOAST);
	};
	const write = (i: number, byHand: boolean) => {
		const f = flights[i];
		const change = changes.take(i);
		Object.assign(f, change);
		// Orange stays only on the latest change, on the board and on the phone.
		root.querySelectorAll('.hot').forEach((el) => el.classList.remove('hot'));
		for (const el of Object.values(values)) el.classList.remove('hot');
		board.set(i, row(f), { gap: 14, hot: true }, label(f, i));
		const [column, value] = Object.entries(change)[0];
		// Spoken only when the visitor made the change.
		sql.setAttribute('aria-live', byHand ? 'polite' : 'off');
		sql.textContent = `UPDATE flights SET ${column} = '${value}' WHERE id = ${f.id};`;
		if (i !== MINE) return;
		restart(wire, 'go');
		setTimeout(() => arrive(change), still.matches ? 0 : TRAVEL);
	};

	let playing = !still.matches;
	const show = () => (pause.textContent = playing ? 'Pause' : 'Play');
	show();
	pause.hidden = false;
	pause.addEventListener('click', () => {
		playing = !playing;
		show();
	});
	board.rows.forEach(({ el }, i) =>
		el.addEventListener('click', () => {
			playing = false;
			show();
			write(i, true);
		}),
	);

	let seen = true;
	new IntersectionObserver(([entry]) => (seen = entry.isIntersecting)).observe(root);
	let turn = 0;
	setInterval(() => {
		if (playing && seen && !document.hidden) write(ORDER[turn++ % ORDER.length], false);
	}, EVERY);
}
