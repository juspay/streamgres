// @ts-check
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

const repo = 'https://github.com/juspay/streamgres';

export default defineConfig({
	integrations: [
		starlight({
			title: 'streamgres',
			logo: { src: './src/assets/mark.svg' },
			description:
				'Live queries over PostgreSQL. Subscribe to SQL and receive every change to the result, maintained incrementally.',
			social: [{ icon: 'github', label: 'GitHub', href: repo }],
			editLink: { baseUrl: `${repo}/edit/main/site/` },
			lastUpdated: true,
			customCss: ['./src/styles/theme.css'],
			components: {
				SocialIcons: './src/components/SocialIcons.astro',
			},
			sidebar: [
				{
					label: 'Get started',
					items: [
						{ label: 'What is Streamgres', slug: 'docs' },
						{ label: 'Library quickstart', slug: 'docs/start/library' },
						{ label: 'Server quickstart', slug: 'docs/start/server' },
					],
				},
				{
					label: 'Concepts',
					items: [
						{ label: 'How it works', slug: 'docs/concepts/how-it-works' },
						{ label: 'Routing and shared views', slug: 'docs/concepts/routing' },
						{ label: 'Windows', slug: 'docs/concepts/windows' },
						{ label: 'Joins and EXISTS', slug: 'docs/concepts/joins' },
						{ label: 'Consistency', slug: 'docs/concepts/consistency' },
						{ label: 'Query planning and limits', slug: 'docs/concepts/planning' },
						{ label: 'Query semantics', slug: 'docs/concepts/semantics' },
					],
				},
				{
					label: 'Library',
					items: [{ label: 'Using the library', slug: 'docs/library/guide' }],
				},
				{
					label: 'Server',
					items: [
						{ label: 'PostgreSQL setup', slug: 'docs/server/postgres' },
						{ label: 'The application server', slug: 'docs/server/app-server' },
						{ label: 'Schema changes', slug: 'docs/server/schema-changes' },
						{ label: 'Configuration reference', slug: 'docs/server/configuration' },
					],
				},
				{
					label: 'Integrations',
					items: [{ label: 'Zero clients', slug: 'docs/integrations/zero' }],
				},
				{
					label: 'Operate',
					items: [
						{ label: 'Deploy', slug: 'docs/operate/deploy' },
						{ label: 'Observability', slug: 'docs/operate/observability' },
					],
				},
				{
					label: 'Project',
					items: [
						{ label: 'Status', slug: 'docs/project/status' },
						{ label: 'Benchmarks', slug: 'docs/project/benchmarks' },
						{ label: 'Contributing', slug: 'docs/project/contributing' },
					],
				},
			],
		}),
	],
});
