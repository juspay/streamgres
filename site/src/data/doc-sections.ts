// The six sections of the docs, for the tiles on the docs' first page, their
// Markdown twin and the icon above each page title.

export const docSections = [
	{ icon: 'start', name: 'Get started', say: 'Decide if it fits, then put one query live', href: '/docs/why/' },
	{ icon: 'concepts', name: 'Concepts', say: 'Understand it in five minutes', href: '/docs/concepts/how-it-works/' },
	{ icon: 'build', name: 'Build an app', say: 'Connect clients and check permissions', href: '/docs/build/architecture/' },
	{ icon: 'operate', name: 'Run in production', say: 'Prepare PostgreSQL, deploy and watch it', href: '/docs/operate/postgres/' },
	{ icon: 'reference', name: 'Reference', say: 'Check that your queries work', href: '/docs/reference/queries/' },
	{ icon: 'project', name: 'Project', say: 'Performance, roadmap and contributing', href: '/docs/project/benchmarks/' },
] as const;

/** The section a docs page belongs to: `docs/build/app-server` is in `build`. */
export const sectionOf = (id: string) => docSections.find((s) => s.icon === id.split('/')[1]) ?? docSections[0];
