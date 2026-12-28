// The hero: one board of flights, and a phone that watches one query on it. A
// write turns only the letters it changes. When the flight is in the phone's
// result, before or after the write, it also runs down the wire to the phone. The
// visitor picks the query. A simulation: it all lives in the page.

import { Board } from './flaps';
import { MINE, row, seedFlights, sentence, timetable, watches, type Change, type Flight } from './flights';

const EVERY = 3400;
const TRAVEL = 480; // down the wire
const TOAST = 2600;
const clock = (at: Date) => at.toTimeString().slice(0, 5);

export function startHero() {
	const find = (id: string) => document.getElementById(id);
	const root = find('board');
	const phone = find('phone');
	const toast = find('toast');
	const wire = find('wire');
	const sql = find('hero-sql');
	const pause = find('hero-pause');
	const picker = find('phone-watch');
	const list = find('phone-list');
	const pass = find('phone-pass');
	const code = find('phone-code');
	const kind = find('phone-kind');
	const title = find('phone-title');
	const where = find('phone-where');
	if (!root || !phone || !toast || !wire || !sql || !pause) return;
	if (!picker || !list || !pass || !code || !kind || !title || !where) return;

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
	let watch = watches[0];
	let turn = 0;
	const unmark = () => {
		root.querySelectorAll('.hot').forEach((el) => el.classList.remove('hot'));
		phone.querySelectorAll('.hot').forEach((el) => el.classList.remove('hot'));
	};

	// The phone as a list, for the queries that can hold more than one flight.
	const item = (f: Flight) => {
		const li = document.createElement('li');
		li.dataset.id = String(f.id);
		li.append(document.createElement('span'), document.createElement('b'));
		fill(li, f);
		return li;
	};
	const fill = (li: HTMLElement, f: Flight) => {
		li.firstElementChild!.textContent = f.to;
		li.lastElementChild!.textContent = watch.id === 'gate' ? f.departs : f.gate;
	};
	const none = () => {
		const li = document.createElement('li');
		li.className = 'none';
		li.textContent = 'No flights right now';
		return li;
	};
	const draw = () => {
		const rows = flights.filter(watch.takes).map(item);
		list.replaceChildren(...(rows.length ? rows : [none()]));
	};
	/** Puts one flight in, out or up to date, leaving the other rows alone. */
	const patch = (f: Flight) => {
		const old = list.querySelector<HTMLElement>(`[data-id="${f.id}"]:not(.out)`);
		if (watch.takes(f)) {
			const li = old ?? item(f);
			fill(li, f);
			li.classList.add('hot');
			if (old) return;
			li.classList.add('in');
			list.querySelector('.none')?.remove();
			const next = [...list.children].find((el) => Number((el as HTMLElement).dataset.id) > f.id);
			list.insertBefore(li, next ?? null);
		} else if (old) {
			old.classList.add('out');
			setTimeout(
				() => {
					old.remove();
					if (!list.children.length) list.append(none());
				},
				still.matches ? 0 : 420,
			);
		}
	};
	const choose = (next: (typeof watches)[number]) => {
		watch = next;
		turn = 0;
		unmark();
		toast.classList.remove('in');
		kind.textContent = watch.kind;
		title.textContent = watch.title;
		where.textContent = `WHERE ${watch.where}`;
		const one = watch.id === 'flight';
		pass.hidden = code.hidden = !one;
		list.hidden = one;
		values.gate.textContent = mine.gate;
		values.status.textContent = sentence(mine.status);
		draw();
		sql.setAttribute('aria-live', 'polite');
		sql.textContent = `SELECT * FROM flights WHERE ${watch.where}`;
		[...picker.children].forEach((b, i) => b.setAttribute('aria-pressed', String(watches[i] === watch)));
	};
	picker.hidden = false;
	[...picker.children].forEach((b, i) => b.addEventListener('click', () => choose(watches[i])));

	let leave = 0;
	/** The change reaches the phone. `what` is what it does to the phone's result. */
	const arrive = (f: Flight, change: Change, what: 'added' | 'changed' | 'removed') => {
		if (watch.id !== 'flight') patch(f);
		else {
			values.gate.textContent = mine.gate;
			values.status.textContent = sentence(mine.status);
			for (const [key, el] of Object.entries(values)) el.classList.toggle('hot', key in change);
		}
		const news = change.gate ? `Gate changed to ${change.gate}` : change.status === 'on time' ? 'Back on time' : `Now ${change.status}`;
		toast.querySelector('b')!.textContent = watch.id === 'flight' || what === 'changed' ? news : what === 'added' ? `${f.to} added` : `${f.to} removed`;
		toast.querySelector('span')!.textContent = watch.id === 'flight' || what === 'changed' ? `Flight ${f.id} to ${f.to}` : news;
		toast.classList.add('in');
		restart(phone, 'buzz');
		clearTimeout(leave);
		leave = window.setTimeout(() => toast.classList.remove('in'), TOAST);
	};
	const write = (i: number, byHand: boolean) => {
		const f = flights[i];
		const change = changes.take(i);
		const was = watch.takes(f);
		Object.assign(f, change);
		const is = watch.takes(f);
		// Orange stays only on the latest change, on the board and on the phone.
		unmark();
		board.set(i, row(f), { gap: 14, hot: true }, label(f, i));
		const [column, value] = Object.entries(change)[0];
		// Spoken only when the visitor made the change.
		sql.setAttribute('aria-live', byHand ? 'polite' : 'off');
		sql.textContent = `UPDATE flights SET ${column} = '${value}' WHERE id = ${f.id};${was || is ? '' : ' -- not sent to the phone'}`;
		// Neither in the phone's result before nor after: the phone hears nothing.
		if (!was && !is) return;
		const from = watch;
		wire.style.setProperty('--row', String(i));
		restart(wire, 'go');
		setTimeout(() => watch === from && arrive(f, change, !was ? 'added' : is ? 'changed' : 'removed'), still.matches ? 0 : TRAVEL);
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
	setInterval(() => {
		if (playing && seen && !document.hidden) write(watch.order[turn++ % watch.order.length], false);
	}, EVERY);
}
