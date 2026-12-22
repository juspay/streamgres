// @ts-check
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import { satteri } from '@astrojs/markdown-satteri';
import { cellBullets } from './src/plugins/cell-bullets.mjs';

const repo = 'https://github.com/juspay/streamgres';

export default defineConfig({
	markdown: { processor: satteri({ hastPlugins: [cellBullets] }) },
	integrations: [
		starlight({
			title: 'streamgres',
			logo: { dark: './src/assets/mark.svg', light: './src/assets/mark-light.svg' },
			description:
				'Live queries over PostgreSQL. Subscribe to SQL and receive every change to the result, maintained incrementally.',
			social: [{ icon: 'github', label: 'GitHub', href: repo }],
			editLink: { baseUrl: `${repo}/edit/main/site/` },
			lastUpdated: true,
			customCss: ['./src/styles/fonts.css', './src/styles/theme.css'],
			expressiveCode: {
				styleOverrides: {
					borderRadius: '0.7rem',
					borderColor: 'var(--code-line)',
					codeBackground: 'var(--code-bg)',
					frames: {
						editorTabBarBackground: 'var(--code-bar)',
						editorActiveTabBackground: 'var(--code-bg)',
						editorActiveTabIndicatorTopColor: 'var(--sl-color-accent)',
						terminalBackground: 'var(--code-bg)',
						terminalTitlebarBackground: 'var(--code-bar)',
						terminalTitlebarBorderBottomColor: 'var(--code-line)',
						terminalTitlebarDotsOpacity: '0.35',
						frameBoxShadowCssValue: 'none',
					},
				},
			},
			components: {
				SocialIcons: './src/components/SocialIcons.astro',
			},
			sidebar: [
				{
					label: 'Start here',
					items: [
						{ label: 'Overview', slug: 'docs' },
						{ label: 'Why Streamgres', slug: 'docs/why' },
						{ label: 'Library quickstart', slug: 'docs/start/library' },
						{ label: 'Server quickstart', slug: 'docs/start/server' },
						{ label: 'Performance', slug: 'docs/project/benchmarks' },
					],
				},
				{
					label: 'Understand',
					items: [
						{ label: 'How it works', slug: 'docs/concepts/how-it-works' },
						{ label: 'Routing and shared views', slug: 'docs/concepts/routing' },
						{ label: 'Windows', slug: 'docs/concepts/windows' },
						{ label: 'Joins and EXISTS', slug: 'docs/concepts/joins' },
						{ label: 'Consistency', slug: 'docs/concepts/consistency' },
						{ label: 'Query planning and limits', slug: 'docs/concepts/planning' },
						{ label: 'Query semantics', slug: 'docs/concepts/semantics' },
						{ label: 'Limits', slug: 'docs/concepts/limits' },
						{ label: 'Glossary', slug: 'docs/concepts/glossary' },
					],
				},
				{
					label: 'Build and connect',
					items: [
												{ label: 'Architecture and permissions', slug: 'docs/build/architecture' },
						{ label: 'The application server', slug: 'docs/server/app-server' },
						{ label: 'Zero clients', slug: 'docs/integrations/zero' },
						{ label: 'Migrate from zero-cache', slug: 'docs/integrations/migrate-from-zero-cache' },
					],
				},
				{
					label: 'Operate',
					items: [
						{ label: 'PostgreSQL setup', slug: 'docs/server/postgres' },
						{ label: 'Schema changes', slug: 'docs/server/schema-changes' },
						{ label: 'Configuration', slug: 'docs/server/configuration' },
						{ label: 'Deploy', slug: 'docs/operate/deploy' },
						{ label: 'Observability', slug: 'docs/operate/observability' },
						{ label: 'Troubleshooting', slug: 'docs/operate/troubleshooting' },
					],
				},
				{
					label: 'Project',
					items: [
						{ label: 'Status', slug: 'docs/project/status' },
												{ label: 'Contributing', slug: 'docs/project/contributing' },
						{ label: 'Add a demo', slug: 'docs/project/add-a-demo' },
					],
				},
			],
		}),
	],
});
