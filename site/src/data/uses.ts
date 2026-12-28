// "What to use it for": six small apps. Each has a query that Streamgres can keep
// live and a few frames, one per write, drawn as HTML at build time and in the
// browser. The class "hot" marks what the latest write changed. The app queries
// run on the sync server; the cache and the count run in the Rust library.

import type { Icon } from './icons';

export interface Use {
	id: Icon;
	name: string;
	say: string;
	sql: string;
	runs: 'server' | 'library';
	frames: string[];
}

export const guides = {
	server: { text: 'Run the sync server', href: '/docs/start/server/' },
	library: { text: 'Add the Rust library', href: '/docs/start/library/' },
};

const mark = (hot: boolean) => (hot ? ' class="hot"' : '');
const line = (name: string, value: string, hot = false) => `<div class="row"><span>${name}</span><b${mark(hot)}>${value}</b></div>`;

type Ticket = [title: string, owner: string];
const inbox = (tickets: Ticket[], hot = -1, joined = false) =>
	tickets.map(([title, owner], i) => (joined && i === hot ? `<div class="enter">${line(title, owner, true)}</div>` : line(title, owner, i === hot))).join('');
const [refund, size, login, late, invoice]: Ticket[] = [
	['Refund hasn’t arrived', 'Billing'],
	['Wrong size delivered', 'Free'],
	['Can’t log in', 'Accounts'],
	['Parcel is late', 'Free'],
	['Invoice copy please', 'Free'],
];
const taken: Ticket = [size[0], 'You'];

const messages: [text: string, mine: boolean][] = [
	['Site is slow', false],
	['Looking now', true],
	['Found it, one bad query', true],
	['Fixed', true],
	['Nice, much faster', false],
];
const chat = (last: number) =>
	messages.slice(0, last + 1).map(([text, mine], i) => `<p class="said${mine ? ' mine' : ''}${i === last ? ' hot enter' : ''}">${text}</p>`).join('');

const stops: [name: string, at: number][] = [['Paid', 3], ['Packed', 35], ['On its way', 67], ['Delivered', 97]];
const order = (now: number) =>
	`<p class="big enter">${stops[now][0]}</p>
	<div class="track"><i style="--from:${stops[Math.max(0, now - 1)][1]}%;--to:${stops[now][1]}%"></i></div>
	<div class="stops">${stops.map(([name], i) => `<span${i === now ? ' class="now"' : ''}>${name}</span>`).join('')}</div>`;

const steps = ['Read the issue', 'Write the fix', 'Run the tests', 'Open a pull request'];
const agent = (now: number) =>
	steps
		.map((step, i) => {
			const state = i < now ? 'Done' : i === now ? 'Running' : 'Waiting';
			return `<div class="row ${state.toLowerCase()}"><u></u><span>${step}</span><b${mark(i === now)}>${state}</b></div>`;
		})
		.join('');

const stock: [name: string, left: number[]][] = [
	['Trail runner', [14, 14, 13, 13, 12]],
	['City sneaker', [6, 5, 5, 4, 4]],
	['Rain boot', [20, 20, 20, 20, 20]],
];
const shelf = (now: number) =>
	stock
		.map(([name, left]) => {
			const before = left[Math.max(0, now - 1)];
			const hot = left[now] !== before;
			return `<div class="row"><span>${name}</span><div class="level"><i${mark(hot)} style="--from:${before * 5}%;--to:${left[now] * 5}%"></i></div><b${mark(hot)}>${left[now]} left</b></div>`;
		})
		.join('');

const count = (jobs: number, i: number) => `<p class="count"><b${mark(i > 0)}>${jobs.toLocaleString('en')}</b>jobs in the queue</p>`;

export const uses: Use[] = [
	{
		id: 'inbox',
		name: 'Shared inbox',
		say: 'Close a ticket and the next one moves up for everyone.',
		sql: "SELECT * FROM tickets WHERE status = 'open' ORDER BY id LIMIT 4",
		runs: 'server',
		frames: [
			inbox([refund, size, login, late]),
			inbox([refund, taken, login, late], 1),
			inbox([taken, login, late, invoice], 3, true),
			inbox([taken, login, [late[0], 'Orders'], invoice], 2),
		],
	},
	{
		id: 'chat',
		name: 'Chat',
		say: 'New messages and edits reach everyone in the channel.',
		sql: 'SELECT * FROM messages WHERE channel = 12 ORDER BY id',
		runs: 'server',
		frames: messages.map((_, i) => chat(i)),
	},
	{
		id: 'orders',
		name: 'Order tracking',
		say: 'Shop, courier and customer see the same status.',
		sql: 'SELECT * FROM orders WHERE id = 501',
		runs: 'server',
		frames: stops.map((_, i) => order(i)),
	},
	{
		id: 'agents',
		name: 'AI agents',
		say: 'Everyone watching sees each step as it finishes.',
		sql: 'SELECT * FROM steps WHERE run_id = 31 ORDER BY id',
		runs: 'server',
		frames: [...steps, ''].map((_, i) => agent(i)),
	},
	{
		id: 'cache',
		name: 'Cache without expiry',
		say: 'Reads come from your service’s memory, and commits keep them current.',
		sql: "SELECT name, stock FROM products WHERE kind = 'shoes' ORDER BY id",
		runs: 'library',
		frames: stock[0][1].map((_, i) => shelf(i)),
	},
	{
		id: 'counts',
		name: 'Live counts',
		say: 'The number moves with each commit. Nothing counts the table again.',
		sql: "SELECT COUNT(*) FROM jobs WHERE status = 'queued'",
		runs: 'library',
		frames: [1204, 1205, 1199, 1202, 1198].map(count),
	},
];
