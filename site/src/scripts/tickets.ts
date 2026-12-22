// The tickets every homepage screen shows, and the small parts they share.
// Icons are <symbol>s in the page (#s-open, #p-1 and so on).

export type Status = 'open' | 'doing' | 'done';
export type Ticket = { id: number; title: string; who: string; area: string; prio: 1 | 2 | 3; status: Status; moved: number };

export const STATUSES: Status[] = ['open', 'doing', 'done'];
export const LABEL: Record<Status, string> = { open: 'Open', doing: 'In progress', done: 'Done' };

export const seedTickets = (): Ticket[] => [
	{ id: 1845, title: 'Login times out on 3G', who: 'maya', area: 'Auth', prio: 3, status: 'open', moved: 9 },
	{ id: 1836, title: 'Retry failed webhooks', who: 'maya', area: 'API', prio: 2, status: 'doing', moved: 8 },
	{ id: 1842, title: 'Export fails on Safari', who: 'dev', area: 'Web', prio: 3, status: 'open', moved: 7 },
	{ id: 1828, title: 'Dark mode flickers on load', who: 'maya', area: 'Web', prio: 1, status: 'done', moved: 6 },
	{ id: 1831, title: 'Invoice PDF shows wrong date', who: 'leo', area: 'Billing', prio: 2, status: 'doing', moved: 5 },
	{ id: 1839, title: 'Search misses archived items', who: 'ana', area: 'Search', prio: 1, status: 'open', moved: 4 },
	{ id: 1824, title: 'Rate limit per workspace', who: 'dev', area: 'API', prio: 2, status: 'done', moved: 3 },
	{ id: 1819, title: 'Bulk edit loses selection', who: 'ana', area: 'Web', prio: 2, status: 'doing', moved: 2 },
];

export function el(tag: string, name: string, text = '') {
	const node = document.createElement(tag);
	node.className = name;
	node.textContent = text;
	return node;
}

export function icon(name: string, id: string) {
	const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
	svg.setAttribute('class', name);
	svg.setAttribute('aria-hidden', 'true');
	const use = document.createElementNS('http://www.w3.org/2000/svg', 'use');
	use.setAttribute('href', `#${id}`);
	svg.append(use);
	return svg;
}

export function setStatus(root: HTMLElement, status: Status) {
	root.dataset.status = status;
	root.querySelector('.st-ic use')?.setAttribute('href', `#s-${status}`);
}

export function setWho(root: HTMLElement, who: string) {
	const node = root.querySelector<HTMLElement>('.who');
	if (!node) return;
	node.dataset.who = who;
	node.textContent = who.slice(0, 2).toUpperCase();
}

/** Restarts the short wash that marks a changed row. */
export function flash(node: HTMLElement) {
	node.classList.remove('hit');
	void node.offsetWidth;
	node.classList.add('hit');
}

/** Our own SQL with its keywords, strings and numbers marked. */
export const paintSql = (sql: string) =>
	sql.replace(/('[^']*'?)|\b(UPDATE|SET|WHERE)\b|\b(\d+)\b/g, (all, text, word) => `<span class="${text ? 'st' : word ? 'kw' : 'nu'}">${all}</span>`);
