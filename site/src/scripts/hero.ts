// The hero: one write in a terminal, and every screen that shows the row moves.
// The board is three live queries, one per status. The phone has two: Maya's
// tickets, and the four changed last. A simulation: it all lives in the page.

import { pulse } from './field';
import { el, flash, icon, LABEL, paintSql, seedTickets, setStatus, setWho, STATUSES, type Status, type Ticket } from './tickets';

const PHONE = 'maya';
const PEOPLE = ['maya', 'dev', 'ana', 'leo'];
const EVERY = 3000;
const FULL = 4; // the most cards a column is filled to on its own

const wait = (ms: number) => new Promise<void>((done) => setTimeout(done, ms));
const pick = <T>(list: T[]) => list[Math.floor(Math.random() * list.length)];
const after = (status: Status) => STATUSES[(STATUSES.indexOf(status) + 1) % 3];

export function startHero() {
	const board = document.getElementById('board');
	const mine = document.getElementById('phone-mine');
	const recent = document.getElementById('phone-recent');
	const sql = document.getElementById('term-sql');
	const term = document.getElementById('term');
	const past = document.getElementById('term-past');
	const said = document.getElementById('hero-said');
	if (!board || !mine || !recent || !sql || !term || !past || !said) return;

	const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;
	const tickets = seedTickets();
	let clock = tickets.length + 1;

	const cards = new Map<number, HTMLElement>();
	for (const t of tickets) {
		const card = el('button', 'card') as HTMLButtonElement;
		card.type = 'button';
		const head = el('span', 'card-head');
		head.append(el('span', 'num', `SUP-${t.id}`), el('span', 'who'));
		const title = el('span', 'card-title');
		title.append(icon('st-ic', 's-open'), el('span', '', t.title));
		const foot = el('span', 'card-foot');
		foot.append(icon('pr-ic', `p-${t.prio}`), el('span', 'tag', t.area));
		foot.lastElementChild!.setAttribute('data-area', t.area);
		card.append(head, title, foot);
		card.addEventListener('click', () => void write(t, { status: after(t.status) }, true));
		board.append(card);
		cards.set(t.id, card);
	}

	// A list on the phone: a row per ticket, shown while the ticket is in it.
	const list = (root: HTMLElement, query: () => Ticket[]) => {
		const rows = new Map<number, HTMLElement>();
		for (const t of tickets) {
			const row = el('li', 'p-row away');
			const text = el('span', 'p-text');
			text.append(el('span', 'p-title', t.title), el('span', 'p-sub'));
			row.append(icon('st-ic', 's-open'), text, el('span', 'who'));
			root.append(row);
			rows.set(t.id, row);
		}
		return () => {
			const found = query();
			root.style.setProperty('--n', String(found.length));
			for (const t of tickets) {
				const row = rows.get(t.id)!;
				const at = found.indexOf(t);
				row.classList.toggle('away', at < 0);
				if (at >= 0) row.style.setProperty('--r', String(at));
				setStatus(row, t.status);
				setWho(row, t.who);
				row.querySelector('.p-sub')!.textContent = `SUP-${t.id} · ${LABEL[t.status]}`;
			}
			return rows;
		};
	};
	const byRecent = (a: Ticket, b: Ticket) => b.moved - a.moved;
	const drawMine = list(mine, () => tickets.filter((t) => t.who === PHONE).sort(byRecent));
	const drawRecent = list(recent, () => [...tickets].sort(byRecent).slice(0, 4));

	const draw = (changed?: Ticket) => {
		STATUSES.forEach((status, c) => {
			const column = tickets.filter((t) => t.status === status).sort(byRecent);
			column.forEach((t, r) => {
				const card = cards.get(t.id)!;
				card.style.setProperty('--c', String(c));
				card.style.setProperty('--r', String(r));
				setStatus(card, t.status);
				setWho(card, t.who);
				card.setAttribute('aria-label', `SUP-${t.id} ${t.title}, ${LABEL[status]}. Move to ${LABEL[after(status)]}`);
			});
			const count = document.querySelector(`.cols [data-status='${status}'] b`);
			if (count) count.textContent = String(column.length);
		});
		const onPhone = [drawMine(), drawRecent()];
		if (!changed) return;
		flash(cards.get(changed.id)!);
		onPhone.forEach((rows) => flash(rows.get(changed.id)!));
	};

	let busy = false;
	let waiting = false;
	let last = 0;
	let ran = '';
	async function write(t: Ticket, change: Partial<Pick<Ticket, 'status' | 'who'>>, byHand = false) {
		if (busy) {
			// A click during another write waits its turn; only one can wait.
			if (!byHand || waiting) return;
			waiting = true;
			while (busy) await wait(40);
			waiting = false;
		}
		// The board may have moved on while this waited.
		if (byHand) change = { status: after(t.status) };
		busy = true;
		last = performance.now();
		if (ran) {
			const line = el('p', 'term-line');
			line.innerHTML = `<b>app=#</b> ${paintSql(ran)}`;
			past!.append(line);
			while (past!.children.length > 2) past!.firstElementChild!.remove();
		}
		const set = change.status ? `status = '${change.status}'` : `assignee = '${change.who}'`;
		const text = `UPDATE tickets SET ${set} WHERE id = ${t.id};`;
		term!.classList.remove('committed');
		if (reduced || byHand) sql!.innerHTML = paintSql(text);
		else {
			for (let i = 2; i <= text.length + 1; i += 2) {
				sql!.innerHTML = paintSql(text.slice(0, i));
				await wait(16);
			}
			await wait(260);
		}
		ran = text;
		term!.classList.add('committed');
		pulse();
		Object.assign(t, change, { moved: ++clock });
		draw(t);
		if (byHand) said!.textContent = `Ticket ${t.id} is now ${LABEL[t.status]}.`;
		await wait(reduced ? 0 : 420);
		busy = false;
	}

	draw();
	if (reduced) return;

	let seen = true;
	new IntersectionObserver(([entry]) => (seen = entry.isIntersecting)).observe(board);
	const room = (t: Ticket) => tickets.filter((x) => x.status === after(t.status)).length < FULL;
	setInterval(() => {
		if (!seen || document.hidden || busy || performance.now() - last < EVERY - 200) return;
		const hers = tickets.filter((t) => t.who === PHONE);
		// Mostly moves, on the phone's tickets when it can be, so both screens react.
		if (Math.random() < 0.25) {
			const give = hers.length > 2;
			void write(pick(give ? hers : tickets.filter((t) => t.who !== PHONE)), { who: give ? pick(PEOPLE.filter((p) => p !== PHONE)) : PHONE });
			return;
		}
		const t = pick((Math.random() < 0.7 ? hers : tickets).filter(room)) ?? pick(tickets.filter(room));
		if (t) void write(t, { status: after(t.status) });
	}, 400);
}
