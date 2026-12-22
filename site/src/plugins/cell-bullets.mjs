// Table cells hold brief bullets written as "- text<br />- text", since
// Markdown has no lists inside tables. This turns each "- " into a styled mark.

const mark = { type: 'element', tagName: 'span', properties: { className: ['cell-mark'] }, children: [] };

const isBreak = (node) =>
	!node || node.tagName === 'br' || node.name === 'br' || (node.type === 'raw' && /^<br\s*\/?>$/.test(node.value.trim()));

export const cellBullets = {
	name: 'cell-bullets',
	element: {
		filter: ['td'],
		visit(cell, ctx) {
			cell.children.forEach((child, i) => {
				if (child.type === 'text' && /^\s*- /.test(child.value) && isBreak(cell.children[i - 1])) {
					ctx.replaceNode(child, [mark, { type: 'text', value: child.value.replace(/^\s*- /, '') }]);
				}
			});
		},
	},
};
