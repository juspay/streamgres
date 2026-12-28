---
title: Add a demo
description: "Add an app built on Streamgres to the demos page with one pull request: a Markdown file and a screenshot."
---

The [demos page](/demos/) lists apps built on Streamgres, by the team and by anyone else. Each demo is one Markdown file in the repository, so adding yours is one pull request.

## What a demo needs

- **It runs on Streamgres:** the library, or the server with Zero clients.
- **People can see it working:** a live link, a public repository, or a short video. At least one.
- **A screenshot:** 16:10, around 1600 × 1000 pixels, PNG or JPEG, under 1 MB.

## Add it

1. Copy `site/src/content/demos/_template.md` to `site/src/content/demos/<your-demo>.md`.
   - The file name becomes the page address: `/demos/<your-demo>/`.
   - Lowercase letters, numbers and dashes only.
2. Put the screenshot next to it, for example `site/src/content/demos/<your-demo>.png`.
3. Fill in the fields below, and write two or three sentences under the front matter.
4. Run `npm run dev` in `site/` and check `/demos/` and your demo's page.
5. Open a pull request titled `Add demo: <name>`.

The build checks every field, so a missing or misspelled one fails with a message naming it.

## Fields

| Field | Required | What it holds |
| --- | --- | --- |
| `name` | Yes | - Up to 40 characters |
| `pitch` | Yes | - One line, up to 90 characters<br />- Shown on the card |
| `by` | Yes | - Your name or team |
| `byUrl` | No | - Link for your name |
| `kind` | No | - `game`, `market`, `chat`, `shop`, `dashboard`, `agents` or `app`<br />- Sets the icon beside the name; `app` if you leave it out |
| `tags` | Yes | - One to three<br />- Reuse existing tags where they fit; they become the filters |
| `added` | Yes | - Date, `YYYY-MM-DD` |
| `image` | Yes | - Path to the screenshot, e.g. `./your-demo.png` |
| `live` | No | - Link to the running demo |
| `repo` | No | - Link to the source |
| `video` | No | - Link to a walkthrough |
| `stats` | No | - Up to three `{ value, label }` numbers<br />- Measured, not estimated |
| `proves` | No | - Up to four `{ title, body }` points on what Streamgres does in it |
| `sql` | No | - One of the live queries it runs |

`featured` is set by maintainers. Featured demos are listed first and appear on the homepage.

## Review

Maintainers check that the links work, that the demo runs on Streamgres, and that any numbers say how they were measured. Demos that stop working may be removed; open a pull request to bring one back.

Not ready for a pull request? Share it in [Show and tell](https://github.com/juspay/streamgres/discussions/new?category=show-and-tell), and we'll help you add it.
