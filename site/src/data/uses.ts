// What Streamgres is for, on the homepage: uses in an app on one side, uses for
// the database on the other. Each has a query that Streamgres can keep live and
// a few writes that change its result. The app queries run on the sync server,
// the database ones in the Rust library.
export type Row = [string, string]; // at most 13 letters, then at most 9
export interface Use {
	id: string;
	name: string;
	say: string;
	sql: string;
	rows: Row[];
	writes: { sql: string; rows: Row[] }[];
}
export interface Side {
	id: 'app' | 'db';
	name: string;
	where: string;
	guide: string;
	href: string;
	uses: Use[];
}

export const LINES = 4;

export const sides: Side[] = [
	{
		id: 'app',
		name: 'In your app',
		where: 'On every open screen',
		guide: 'Run the sync server',
		href: '/docs/start/server/',
		uses: [
			{
				id: 'inbox',
				name: 'Shared inbox',
				say: 'The whole team works from one queue. Close a ticket and the next one moves up.',
				sql: "SELECT * FROM tickets WHERE status = 'open' ORDER BY id LIMIT 4",
				rows: [['Refund', 'new'], ['Wrong size', 'taken'], ['Login fails', 'new'], ['Late parcel', 'new']],
				writes: [
					{ sql: "UPDATE tickets SET owner = 7 WHERE id = 41;", rows: [['Refund', 'taken'], ['Wrong size', 'taken'], ['Login fails', 'new'], ['Late parcel', 'new']] },
					{ sql: "UPDATE tickets SET status = 'closed' WHERE id = 42;", rows: [['Refund', 'taken'], ['Login fails', 'new'], ['Late parcel', 'new'], ['Invoice copy', 'new']] },
				],
			},
			{
				id: 'chat',
				name: 'Chat',
				say: 'A new message, or an edit to an old one, reaches everyone who has the channel open.',
				sql: 'SELECT * FROM messages WHERE channel = 12 ORDER BY id DESC LIMIT 4',
				rows: [['Looking now', '14:02'], ['Site is slow', '14:01'], ['Lunch at one', '12:40'], ['Good morning', '09:03']],
				writes: [
					{ sql: "INSERT INTO messages (channel, body) VALUES (12, 'Found it');", rows: [['Found it', '14:06'], ['Looking now', '14:02'], ['Site is slow', '14:01'], ['Lunch at one', '12:40']] },
					{ sql: "INSERT INTO messages (channel, body) VALUES (12, 'Fixed');", rows: [['Fixed', '14:09'], ['Found it', '14:06'], ['Looking now', '14:02'], ['Site is slow', '14:01']] },
				],
			},
			{
				id: 'orders',
				name: 'Order tracking',
				say: 'The shop, the courier and the customer all see the same status as it changes.',
				sql: 'SELECT * FROM orders WHERE customer_id = 88 ORDER BY id',
				rows: [['Coffee beans', 'packed'], ['Desk lamp', 'paid'], ['Rain jacket', 'delivered']],
				writes: [
					{ sql: "UPDATE orders SET status = 'en route' WHERE id = 501;", rows: [['Coffee beans', 'en route'], ['Desk lamp', 'paid'], ['Rain jacket', 'delivered']] },
					{ sql: "UPDATE orders SET status = 'packed' WHERE id = 502;", rows: [['Coffee beans', 'en route'], ['Desk lamp', 'packed'], ['Rain jacket', 'delivered']] },
				],
			},
			{
				id: 'agents',
				name: 'AI agents at work',
				say: 'The agent writes its progress to a table. Everyone watching sees each step.',
				sql: 'SELECT * FROM steps WHERE run_id = 31 ORDER BY id',
				rows: [['Read issue', 'done'], ['Write fix', 'running'], ['Run tests', 'waiting'], ['Open PR', 'waiting']],
				writes: [
					{ sql: "UPDATE steps SET status = 'done' WHERE id = 2;", rows: [['Read issue', 'done'], ['Write fix', 'done'], ['Run tests', 'waiting'], ['Open PR', 'waiting']] },
					{ sql: "UPDATE steps SET status = 'running' WHERE id = 3;", rows: [['Read issue', 'done'], ['Write fix', 'done'], ['Run tests', 'running'], ['Open PR', 'waiting']] },
				],
			},
		],
	},
	{
		id: 'db',
		name: 'For your database',
		where: 'In your service’s memory',
		guide: 'Add the Rust library',
		href: '/docs/start/library/',
		uses: [
			{
				id: 'cache',
				name: 'Cache without expiry',
				say: 'The first read goes to PostgreSQL. Later ones come from memory, and commits keep it current.',
				sql: "SELECT name, stock FROM products WHERE kind = 'shoes' ORDER BY id",
				rows: [['Runner', '18'], ['Trail boot', '6'], ['Sandal', '40'], ['Loafer', '3']],
				writes: [
					{ sql: 'UPDATE products SET stock = 17 WHERE id = 1;', rows: [['Runner', '17'], ['Trail boot', '6'], ['Sandal', '40'], ['Loafer', '3']] },
					{ sql: 'UPDATE products SET stock = 25 WHERE id = 4;', rows: [['Runner', '17'], ['Trail boot', '6'], ['Sandal', '40'], ['Loafer', '25']] },
				],
			},
			{
				id: 'flags',
				name: 'Flags and settings',
				say: 'Read on every request, changed now and then. Requests read memory, not the database.',
				sql: "SELECT name, enabled FROM flags WHERE app = 'shop' ORDER BY name",
				rows: [['Dark mode', 'true'], ['Gift cards', 'false'], ['New checkout', 'false'], ['Reviews', 'true']],
				writes: [
					{ sql: "UPDATE flags SET enabled = true WHERE name = 'New checkout';", rows: [['Dark mode', 'true'], ['Gift cards', 'false'], ['New checkout', 'true'], ['Reviews', 'true']] },
					{ sql: "UPDATE flags SET enabled = false WHERE name = 'Reviews';", rows: [['Dark mode', 'true'], ['Gift cards', 'false'], ['New checkout', 'true'], ['Reviews', 'false']] },
				],
			},
			{
				id: 'counts',
				name: 'Live counts',
				say: 'The number moves with each commit. Nothing counts the table again.',
				sql: "SELECT COUNT(*) FROM jobs WHERE status = 'queued'",
				rows: [['Count', '1204']],
				writes: [
					{ sql: "INSERT INTO jobs (status) VALUES ('queued');", rows: [['Count', '1205']] },
					{ sql: "UPDATE jobs SET status = 'done' WHERE id <= 6;", rows: [['Count', '1199']] },
				],
			},
			{
				id: 'joins',
				name: 'Joins you repeat',
				say: 'Join once, then follow the changes to both tables.',
				sql: "SELECT o.item, c.city FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.status = 'open' ORDER BY o.id",
				rows: [['Coffee beans', 'Oslo'], ['Desk lamp', 'Lisbon'], ['Rain jacket', 'Oslo']],
				writes: [
					{ sql: "UPDATE customers SET city = 'Bergen' WHERE id = 88;", rows: [['Coffee beans', 'Bergen'], ['Desk lamp', 'Lisbon'], ['Rain jacket', 'Bergen']] },
					{ sql: "UPDATE orders SET status = 'sent' WHERE id = 502;", rows: [['Coffee beans', 'Bergen'], ['Rain jacket', 'Bergen']] },
				],
			},
		],
	},
];
