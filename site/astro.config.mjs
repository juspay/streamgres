// @ts-check
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import { satteri } from '@astrojs/markdown-satteri';
import { discord, repo } from './src/data/links.mjs';
import { boardCode } from './src/plugins/board-code.mjs';
import { cellBullets } from './src/plugins/cell-bullets.mjs';

export default defineConfig({
	site: process.env.SITE_URL, // where the site is served, such as https://example.com
	markdown: { processor: satteri({ hastPlugins: [cellBullets] }) },
	integrations: [
		starlight({
			title: 'streamgres',
			logo: { src: './src/assets/mark.svg', alt: '' },
			description:
				'An open-source live query and sync engine for PostgreSQL, written in Rust. Subscribe to a query and receive only the rows that change.',
			social: [
				...(discord ? [{ icon: /** @type {const} */ ('discord'), label: 'Discord', href: discord }] : []),
				{ icon: 'github', label: 'GitHub', href: repo },
			],
			editLink: { baseUrl: `${repo}/edit/main/site/` },
			lastUpdated: true,
			customCss: ['./src/styles/fonts.css', './src/styles/theme.css'],
			expressiveCode: {
				themes: [boardCode],
				styleOverrides: {
					borderRadius: '5px',
					borderWidth: '0px',
					codeBackground: 'var(--code-bg)',
					focusBorder: '#ff6a13',
					frames: {
						editorTabBarBackground: 'var(--code-bg)',
						editorActiveTabBackground: 'var(--code-bg)',
						editorActiveTabForeground: '#b9b7af',
						editorActiveTabIndicatorTopColor: 'transparent',
						terminalBackground: 'var(--code-bg)',
						terminalTitlebarBackground: 'var(--code-bg)',
						terminalTitlebarForeground: '#b9b7af',
						terminalTitlebarBorderBottomColor: 'transparent',
						terminalTitlebarDotsOpacity: '0',
						frameBoxShadowCssValue: 'none',
					},
				},
			},
			disable404Route: true, // src/pages/404.astro
			components: {
				Footer: './src/components/DocsFooter.astro',
				Head: './src/components/Head.astro',
				PageTitle: './src/components/PageTitle.astro',
				SocialIcons: './src/components/SocialIcons.astro',
			},
			sidebar: [
				{
					label: 'Get started',
					items: [
						{ label: 'What is Streamgres', slug: 'docs' },
						{ label: 'Why Streamgres', slug: 'docs/why' },
						{ label: 'Sync server quickstart', slug: 'docs/start/server' },
						{ label: 'Rust library quickstart', slug: 'docs/start/library' },
					],
				},
				{
					label: 'Concepts',
					items: [
						{ label: 'How it works', slug: 'docs/concepts/how-it-works' },
						{ label: 'Sync and consistency', slug: 'docs/concepts/sync' },
						{ label: 'Local-first apps', slug: 'docs/concepts/local-first' },
					],
				},
				{
					label: 'Build an app',
					items: [
						{ label: 'Architecture and permissions', slug: 'docs/build/architecture' },
						{ label: 'Your application server', slug: 'docs/build/app-server' },
						{ label: 'Connect Zero clients', slug: 'docs/build/zero-clients' },
						{ label: 'Migrate from zero-cache', slug: 'docs/build/migrate-from-zero-cache' },
					],
				},
				{
					label: 'Run in production',
					items: [
						{ label: 'Prepare PostgreSQL', slug: 'docs/operate/postgres' },
						{ label: 'Deploy', slug: 'docs/operate/deploy' },
						{ label: 'Schema changes', slug: 'docs/operate/schema-changes' },
						{ label: 'Observability', slug: 'docs/operate/observability' },
						{ label: 'Troubleshooting', slug: 'docs/operate/troubleshooting' },
					],
				},
				{
					label: 'Reference',
					items: [
						{ label: 'Supported SQL', slug: 'docs/reference/queries' },
						{ label: 'Limits', slug: 'docs/reference/limits' },
						{ label: 'Configuration', slug: 'docs/reference/configuration' },
						{ label: 'Rust API', link: 'https://docs.rs/streamgres/latest/streamgres/' },
						{ label: 'Glossary', slug: 'docs/reference/glossary' },
					],
				},
				{
					label: 'Project',
					items: [
						{ label: 'Performance', slug: 'docs/project/benchmarks' },
						{ label: 'Roadmap and changelog', slug: 'docs/project/changelog' },
						{ label: 'Contributing', slug: 'docs/project/contributing' },
						{ label: 'Add a demo', slug: 'docs/project/add-a-demo' },
					],
				},
			],
		}),
	],
});
