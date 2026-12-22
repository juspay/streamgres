// The tickets every board on the homepage shows, and how each board lays a
// ticket out. Used at build time to draw the boards and in the browser to
// change them.

export type Status = 'open' | 'doing' | 'done';
export type Ticket = { id: number; title: string; who: string; status: Status; changed: string };

export const STATUSES: Status[] = ['open', 'doing', 'done'];
export const next = (status: Status) => STATUSES[(STATUSES.indexOf(status) + 1) % STATUSES.length];

export const seedTickets = (): Ticket[] => [
	{ id: 1845, title: 'Login timeout', who: 'Maya', status: 'open', changed: '09:41:07' },
	{ id: 1842, title: 'Export fails', who: 'Dev', status: 'open', changed: '09:40:52' },
	{ id: 1839, title: 'Search misses items', who: 'Ana', status: 'open', changed: '09:38:19' },
	{ id: 1836, title: 'Retry webhook', who: 'Maya', status: 'doing', changed: '09:37:44' },
	{ id: 1831, title: 'Invoice date wrong', who: 'Leo', status: 'doing', changed: '09:33:02' },
	{ id: 1828, title: 'Dark mode bug', who: 'Maya', status: 'done', changed: '09:29:36' },
	{ id: 1824, title: 'Rate limits', who: 'Dev', status: 'done', changed: '09:21:10' },
];

/** The phone in the hero shows this person's tickets. */
export const PHONE = 'Maya';
export const mine = (tickets: Ticket[]) => tickets.filter((t) => t.who === PHONE);
export const openCount = (tickets: Ticket[]) => String(tickets.filter((t) => t.status === 'open').length).padStart(2);

// One string per column, in the order the board declares its columns.
export const fullRow = (t: Ticket) => [String(t.id), t.title, t.who, t.status, '', t.changed];
export const phoneRow = (t: Ticket) => [t.title, t.status];
