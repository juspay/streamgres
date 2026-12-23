// The hero: an airport as three live queries over one table. One write changes a
// flight, and only the boards whose query matches it turn, letter by letter.
// A simulation: it all lives in the page.

import { Board } from './flaps';
import { fullRow, GATE, gateRows, MINE, phoneRows, seedFlights, timetable, type Change, type Flight } from './flights';

const EVERY = 3400;
// Which flight the page changes on its own: first one that all three boards
// show, then one that only the departures board does.
const ORDER = [1, 2, 4, 0, 6, 1, 5, 3];
const clock = (at: Date) => at.toTimeString().slice(0, 5);

export function startHero() {
	const find = (id: string) => document.getElementById(id);
	const roots = [find('all'), find('phone'), find('gate')];
	const sql = find('hero-sql');
	const hit = find('hero-hit');
	const pause = find('hero-pause') as HTMLButtonElement | null;
	if (roots.some((root) => !root) || !sql || !hit || !pause) return;
	const [all, phone, gate] = roots.map((root) => new Board(root!));

	const flights = seedFlights();
	const changes = timetable();
	const words = (change: Change) => (change.gate ? `gate ${change.gate}` : change.status);
	const label = (f: Flight, i: number) => `${f.departs} to ${f.to}, flight ${f.id}, gate ${f.gate}, ${f.status}. Change to ${words(changes.peek(i))}`;
	const showPhone = (wait = 0) => phoneRows(flights).forEach((row, y) => phone.set(y, row, { wait }));
	const showGate = (wait = 0) => gateRows(flights).forEach((row, y) => gate.set(y, row, { wait }));

	// The page was built earlier: these flights leave in the visitor's next hours.
	const five = 5 * 60_000;
	const first = Math.ceil(Date.now() / five) * five;
	const minutes = [15, 20, 30, 40, 45, 55, 70];
	flights.forEach((f, i) => {
		f.departs = clock(new Date(first + minutes[i] * 60_000));
		all.set(i, fullRow(f), { spins: 0 }, label(f, i));
	});
	showPhone();
	showGate();
	[all, phone, gate].forEach((board) => board.fill());

	const write = (i: number, byHand: boolean) => {
		const f = flights[i];
		const wasHere = f.gate === GATE;
		const change = changes.take(i);
		Object.assign(f, change);
		all.set(i, fullRow(f), {}, label(f, i));
		const changed = ['Departures'];
		if (f.id === MINE) {
			showPhone(90);
			changed.push('Your phone');
		}
		if (wasHere || f.gate === GATE) {
			showGate(130);
			changed.push(`Gate ${GATE}`);
		}
		const [column, value] = Object.entries(change)[0];
		sql.textContent = `UPDATE flights SET ${column} = '${value}' WHERE id = ${f.id};`;
		hit.textContent = `Changed: ${changed.join(', ')}`;
		// Spoken only when the visitor made the change.
		hit.setAttribute('aria-live', byHand ? 'polite' : 'off');
	};

	let playing = !matchMedia('(prefers-reduced-motion: reduce)').matches;
	const show = () => (pause.textContent = playing ? 'Pause' : 'Play');
	show();
	pause.hidden = false;
	pause.addEventListener('click', () => {
		playing = !playing;
		show();
	});
	all.rows.forEach((row, i) =>
		row.el.addEventListener('click', () => {
			playing = false;
			show();
			hit.setAttribute('aria-live', 'polite');
			write(i, true);
		}),
	);

	let seen = true;
	new IntersectionObserver(([entry]) => (seen = entry.isIntersecting)).observe(all.root);
	let turn = 0;
	setInterval(() => {
		if (playing && seen && !document.hidden) write(ORDER[turn++ % ORDER.length], false);
	}, EVERY);
}
