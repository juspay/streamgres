import type { APIRoute, GetStaticPaths } from 'astro';
import { getCollection, type CollectionEntry } from 'astro:content';
import { docSections } from '../data/doc-sections';
import { queries, writes } from '../data/matching';
import { asMarkdown, type State } from '../data/roadmap';

// Every docs page as plain Markdown, at its path plus `.md`
// (/docs/concepts/how-it-works.md), for AI agents and tools that read text.
export const getStaticPaths: GetStaticPaths = async () => {
	const docs = await getCollection('docs');
	return docs.map((entry) => ({ params: { slug: entry.id }, props: { entry } }));
};

// A <Sequence> diagram as numbered steps: "1. Client → Streamgres: label (note)".
function sequence(block: string): string {
	const lanes = [...(block.match(/lanes=\{\[([^\]]*)\]\}/)?.[1] ?? '').matchAll(/'([^']*)'/g)].map((m) => m[1]);
	const steps = [...block.matchAll(/from:\s*(\d+),\s*to:\s*(\d+),\s*label:\s*'([^']*)'(?:,\s*note:\s*'([^']*)')?/g)].map(
		(m, i) => `${i + 1}. ${lanes[Number(m[1])]} → ${lanes[Number(m[2])]}: ${m[3]}${m[4] ? ` (${m[4]})` : ''}`,
	);
	const caption = block.match(/caption="([^"]*)"/)?.[1];
	return [...steps, ...(caption ? ['', caption] : [])].join('\n');
}

// <Matching /> as a table: what each live query receives for each write.
const matching = () =>
	[
		`| Live query | ${writes.map((w) => w.name).join(' | ')} |`,
		`| --- |${' --- |'.repeat(writes.length)}`,
		...queries.map((q, i) => `| ${q} | ${writes.map((w) => w.gets[i]).join(' | ')} |`),
	].join('\n');

// MDX imports and component tags mean nothing as text: drop the imports and
// replace each component with plain Markdown.
function plain(body: string): string {
	return body
		.replace(/^import .*$/gm, '')
		.replace(/<Pending what="([^"]*)"\s*\/>/g, '> Coming: $1')
		.replace(/<DocSections\s*\/>/g, () => docSections.map((s) => `- [${s.name}](${s.href}): ${s.say}`).join('\n'))
		.replace(/<Matching\s*\/>/g, matching)
		.replace(/<Roadmap state="(\w+)"\s*\/>/g, (_, state: State) => asMarkdown(state))
		.replace(/<LiveCounters\s*\/>/g, '')
		.replace(/<Sequence[\s\S]*?\n\/>/g, sequence)
		.replace(/<\/?Tabs>/g, '')
		.replace(/<TabItem label="([^"]*)">/g, '### $1')
		.replace(/<\/TabItem>/g, '')
		.replace(/<\/?Steps>/g, '')
		.replace(/\n{3,}/g, '\n\n')
		.trim();
}

export const GET: APIRoute = ({ props }) => {
	const { entry } = props as { entry: CollectionEntry<'docs'> };
	const { title, description } = entry.data;
	const text = `# ${title}\n\n> ${description ?? ''}\n\n${plain(entry.body ?? '')}\n`;
	return new Response(text, { headers: { 'Content-Type': 'text/markdown; charset=utf-8' } });
};
