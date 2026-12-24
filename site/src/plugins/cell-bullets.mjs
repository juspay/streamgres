// Table cells hold brief bullets written as "- text<br />- text", since
// Markdown has no lists inside tables. This turns each "- " into a styled mark.
// It also marks what a phone must not break: a short value ("7.2 ms") stays on
// one line, and a short first column stays in view when the table scrolls.

const SHORT = 14; // characters

const mark = { type: 'element', tagName: 'span', properties: { className: ['cell-mark'] }, children: [] };

const isBreak = (node) =>
	!node || node.tagName === 'br' || node.name === 'br' || (node.type === 'raw' && /^<br\s*\/?>$/.test(node.value.trim()));

const text = (node) => node.value ?? (node.children ?? []).map(text).join('');
const isShort = (cell) => text(cell).trim().length <= SHORT && !cell.children.some((child) => child.type !== 'text' && isBreak(child));
const named = (node, name) => (node.children ?? []).flatMap((child) => (child.tagName === name ? [child] : named(child, name)));

export const cellBullets = {
	name: 'cell-bullets',
	element: [
		{
			filter: ['td'],
			visit(cell, ctx) {
				if (isShort(cell)) ctx.setProperty(cell, 'className', ['short']);
				cell.children.forEach((child, i) => {
					if (child.type === 'text' && /^\s*- /.test(child.value) && isBreak(cell.children[i - 1])) {
						ctx.replaceNode(child, [mark, { type: 'text', value: child.value.replace(/^\s*- /, '') }]);
					}
				});
			},
		},
		{
			filter: ['table'],
			visit(table, ctx) {
				const first = named(table, 'tr').map((row) => row.children.find((cell) => cell.tagName === 'th' || cell.tagName === 'td'));
				if (first.every((cell) => cell && isShort(cell))) ctx.setProperty(table, 'className', ['pin']);
			},
		},
	],
};
