// The hero: three boards over the same tickets. One write changes a row, and
// each board turns only the letters that write changed. A simulation: it all
// lives in the page.

import { Board } from './flaps';
import { fullRow, mine, next, openCount, phoneRow, seedTickets, type Ticket } from './tickets';

const EVERY = 3400;
const ORDER = [1, 3, 4, 0, 6, 2, 5]; // which row the page changes on its own
const clock = (at: Date) => at.toTimeString().slice(0, 8);

export function startHero() {
	const find = (id: string) => document.getElementById(id);
	const roots = [find('all'), find('phone'), find('open-count')];
	const sql = find('hero-sql');
	const hit = find('hero-hit');
	const pause = find('hero-pause') as HTMLButtonElement | null;
	if (roots.some((root) => !root) || !sql || !hit || !pause) return;
	const [all, phone, open] = roots.map((root) => new Board(root!));

	const tickets = seedTickets();
	// Maya's tickets never change hands here, so each keeps its row on the phone.
	const hers = mine(tickets);
	const label = (t: Ticket) => `${t.id} ${t.title}, ${t.who}, ${t.status}. Move to ${next(t.status)}`;

	// The page was built earlier: give the rows times from the last few minutes.
	const now = Date.now();
	tickets.forEach((t, i) => {
		t.changed = clock(new Date(now - (i * i * 23 + i * 31 + 12) * 1000));
		all.set(i, fullRow(t), { spins: 0 }, label(t));
	});
	[all, phone, open].forEach((board) => board.fill());

	const write = (i: number, byHand: boolean) => {
		const t = tickets[i];
		const was = t.status;
		t.status = next(was);
		t.changed = clock(new Date());
		all.set(i, fullRow(t), {}, label(t));
		const changed = ['Every ticket'];
		if (hers.includes(t)) {
			phone.set(hers.indexOf(t), phoneRow(t), { wait: 90 });
			changed.push('Maya’s phone');
		}
		if (was === 'open' || t.status === 'open') {
			open.set(0, [openCount(tickets)], { wait: 130 });
			changed.push('Open tickets');
		}
		sql.textContent = `UPDATE tickets SET status = '${t.status}' WHERE id = ${t.id};`;
		hit.textContent = changed.length === 3 ? 'All three boards showed it, so all three changed.' : `Changed: ${changed.join(', ')}. The rest stayed still.`;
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
