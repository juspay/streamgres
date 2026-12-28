import { defineCollection } from 'astro:content';
import { glob } from 'astro/loaders';
import { z } from 'astro/zod';
import { docsLoader } from '@astrojs/starlight/loaders';
import { docsSchema } from '@astrojs/starlight/schema';
import { kindNames } from './data/kinds';

// One Markdown file per demo in src/content/demos/. The file name is the
// demo's URL (/demos/<file name>/); the body is its longer description.
// The format is documented in docs/project/add-a-demo.md.
const demos = defineCollection({
	loader: glob({ pattern: '**/[^_]*.md', base: './src/content/demos' }),
	schema: ({ image }) =>
		z.object({
			name: z.string().max(40),
			pitch: z.string().max(90),
			by: z.string(),
			byUrl: z.url().optional(),
			kind: z.enum(kindNames).default('app'),
			tags: z.array(z.string()).min(1).max(3),
			added: z.coerce.date(),
			featured: z.boolean().default(false),
			// What the card and the demo page show: a screenshot next to the file,
			// or one of the site's drawn previews.
			image: image().optional(),
			preview: z.enum(['book', 'dig']).optional(),
			live: z.url().optional(),
			repo: z.url().optional(),
			video: z.url().optional(),
			stats: z.array(z.object({ value: z.string(), label: z.string() })).max(3).optional(),
			proves: z.array(z.object({ title: z.string(), body: z.string() })).max(4).optional(),
			screen: z.string().optional(),
			sql: z.string().optional(),
		}).refine((d) => d.image || d.preview, {
			message: 'Add a screenshot: put it next to the file and set image: ./<name>.png',
			path: ['image'],
		}),
});

export const collections = {
	docs: defineCollection({ loader: docsLoader(), schema: docsSchema() }),
	demos,
};
