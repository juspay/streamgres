# Streamgres site

The Streamgres website and documentation, built with [Astro Starlight](https://starlight.astro.build).

```bash
cd site
npm install
npm run dev       # http://localhost:4321
npm run build     # static output in dist/
```

## Layout

```text
src/content/docs/index.mdx     homepage
src/content/docs/docs/         documentation, one folder per sidebar group
src/components/SocialIcons.astro top navigation links
src/styles/theme.css           colours and fonts
astro.config.mjs               sidebar and site settings
```

Add a page by creating a Markdown file under `src/content/docs/docs/` and listing it in the sidebar in `astro.config.mjs`.
