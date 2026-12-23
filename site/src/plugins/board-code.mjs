// Code colours for the docs: white on a black case, orange for what gives a
// line its shape, grey for comments. The same in the light and dark docs.
const rule = (foreground, ...scope) => ({ scope, settings: { foreground } });

export const boardCode = {
	name: 'board',
	type: 'dark',
	colors: { 'editor.background': '#111110', 'editor.foreground': '#f6f5f0' },
	settings: [
		{ settings: { background: '#111110', foreground: '#f6f5f0' } },
		rule('#9c9a91', 'comment', 'punctuation.definition.comment'),
		rule('#ff6a13', 'keyword', 'storage', 'entity.name.tag', 'support.type.property-name', 'entity.other.attribute-name'),
		rule('#ffc39f', 'string', 'punctuation.definition.string', 'constant.numeric', 'constant.language'),
		rule('#f6f5f0', 'keyword.operator', 'punctuation', 'variable', 'entity.name.function', 'string.unquoted'),
	],
};
