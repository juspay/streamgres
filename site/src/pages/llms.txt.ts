import type { APIRoute } from 'astro';
import { getCollection } from 'astro:content';

// The llms.txt index: what Streamgres is, then every docs page as a Markdown
// link with its description, in sidebar order where it has one.
export const GET: APIRoute = async () => {
	const docs = (await getCollection('docs')).sort((a, b) => a.id.localeCompare(b.id));
	const section = (prefix: string, heading: string) => {
		const pages = docs.filter((d) => d.id.startsWith(prefix));
		if (pages.length === 0) return '';
		return `## ${heading}\n\n${pages
			.map((d) => `- [${d.data.title}](/${d.id}.md): ${d.data.description ?? ''}`)
			.join('\n')}\n`;
	};
	const top = docs.filter((d) => d.id === 'docs' || d.id === 'docs/why');
	const text = `# Streamgres

> An open-source live query and sync engine for PostgreSQL, written in Rust. Streamgres reads PostgreSQL's logical replication stream and sends each subscriber only the rows that enter, leave or change in its result. It is a Rust library and a WebSocket server that Zero clients connect to.

Instructions for building with Streamgres: [/skill.md](/skill.md)

## Start

${top.map((d) => `- [${d.data.title}](/${d.id}.md): ${d.data.description ?? ''}`).join('\n')}

${section('docs/start/', 'Quickstarts')}
${section('docs/concepts/', 'Concepts')}
${section('docs/build/', 'Build an app')}
${section('docs/operate/', 'Run in production')}
${section('docs/reference/', 'Reference')}
${section('docs/project/', 'Project')}`;
	return new Response(text.replace(/\n{3,}/g, '\n\n'), {
		headers: { 'Content-Type': 'text/plain; charset=utf-8' },
	});
};
