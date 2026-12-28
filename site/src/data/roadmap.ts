// The roadmap, for <Roadmap /> on its docs page and the page's Markdown twin.
// `gives` may hold `code` and [links](/docs/). When something ships,
// move it here to `shipped` and add it to the changelog on the same page.
import type { Icon } from './icons';
import { repo } from './links.mjs';

export const states = {
	next: 'Not started',
	building: 'Being built',
	review: 'In review',
	shipped: 'Shipped',
} as const;
export type State = keyof typeof states;

export type Item = { icon: Icon; name: string; gives: string; pr?: number };

export const roadmap: Record<State, Item[]> = {
	building: [
		{ icon: 'inbox', name: 'Change notifications in the library', gives: '`on_change`: watch a query and receive only the rows that entered, changed or left. Planned for crate version 0.2.0.' },
		{ icon: 'market', name: 'Open benchmark', gives: 'The same app, workload and metrics for each sync engine, which anyone can run. [Results so far](/docs/project/benchmarks/).' },
		{ icon: 'counts', name: 'Aggregates', gives: 'Live `GROUP BY` and `COUNT` on the server.' },
		{ icon: 'monitor', name: 'Streamgres client', gives: 'A protocol and client of its own, in design. Today, apps connect with [Zero clients](/docs/build/zero-clients/).' },
	],
	review: [
		{ icon: 'hourglass', name: 'Retry a query that failed once', gives: 'Without it, later requests for it in the same client group get no rows and no error.', pr: 77 },
		{ icon: 'reference', name: 'Refill a page when an update moves a row down', gives: 'Without it, an `ORDER BY … LIMIT` page can show a row that no longer belongs in it.', pr: 67 },
		{ icon: 'eye', name: 'Leave out rows of inheriting tables', gives: 'Without it, rows of a table that uses `INHERITS` show under its parent, then go stale.', pr: 57 },
		{ icon: 'box', name: 'Read custom types through PgBouncer', gives: 'Without it, reads of enum and extension types can fail with transaction pooling.', pr: 76 },
		{ icon: 'operate', name: 'Remove abandoned replication slots', gives: 'Without it, slots left by a stopped server are removed only at the next start, and only if you [turn that on](/docs/operate/postgres/#replication-slots).', pr: 42 },
	],
	next: [
		{ icon: 'build', name: 'Sharding by table', gives: 'One process can use more than one engine thread.' },
		{ icon: 'shield', name: 'TLS to PostgreSQL', gives: 'An encrypted connection from the server to the database.' },
		{ icon: 'concepts', name: 'More SQL', gives: 'See what is [not supported yet](/docs/reference/queries/#at-a-glance).' },
		{ icon: 'bug', name: 'Fuzzing and long soak tests', gives: 'Run against PostgreSQL, with published results.' },
	],
	shipped: [
		{ icon: 'cache', name: 'Smaller limits share a larger one', gives: 'A subscription uses the rows of a larger `LIMIT` that is already live, instead of reading PostgreSQL.', pr: 66 },
		{ icon: 'counts', name: 'Exact values', gives: '`numeric`, microsecond timestamps, `bytea`, JSON and arrays, from first read to last update.', pr: 43 },
	],
};

export const prUrl = (pr: number) => `${repo}/pull/${pr}`;

/** The items of one state as a Markdown list. */
export const asMarkdown = (state: State) =>
	roadmap[state].map((i) => `- **${i.name}** (${states[state].toLowerCase()}${i.pr ? `, [#${i.pr}](${prUrl(i.pr)})` : ''}): ${i.gives}`).join('\n');

/** `code` and [links](/x/) as HTML. The text comes from this file only. */
export const asHtml = (text: string) =>
	text
		.replace(/&/g, '&amp;')
		.replace(/</g, '&lt;')
		.replace(/`([^`]+)`/g, '<code>$1</code>')
		.replace(/\[([^\]]+)\]\(([^)]+)\)/g, '<a href="$2">$1</a>');
