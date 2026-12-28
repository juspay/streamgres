// Draws the pictures that carry the name outside the site: the one shown with a
// shared link (public/share.png), and the README banner, Discord icon and
// stickers (brand/). Run `npm run brand` after changing the logo, the colours
// or the icons. Needs Google Chrome; set CHROME to use another build of it.

import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { iconPath } from '../src/data/icons.ts';

const CHROME = process.env.CHROME ?? '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';
const site = fileURLToPath(new URL('..', import.meta.url));
const font = readFileSync(site + 'node_modules/@fontsource-variable/archivo/files/archivo-latin-wdth-normal.woff2').toString('base64');
/** Sizes in steps of 8 keep the pixels of the mark sharp. */
const mark = (size, color) =>
	readFileSync(site + 'src/assets/mark.svg', 'utf8').replace('<svg ', `<svg width="${size * 1.0625}" height="${size}" `).replace('color="#111110"', `color="${color}"`);
const icon = (name, size) => `<svg width="${size}" height="${size}" viewBox="0 0 21 21" shape-rendering="crispEdges"><path fill="currentColor" d="${iconPath(name)}"/></svg>`;

const INK = '#111110';
const SIGN = '#ff6a13';

/** Rows of the departures board. The part of a row after `|` is orange. */
const board = (rows, width, columns) => {
	const w = width / columns;
	const cell = (letter, hot) => `<i style="width:${w - 2}px;height:${w * 1.86}px;font-size:${w * 0.96}px;line-height:${w * 1.86}px;${hot ? `color:${SIGN}` : ''}">${letter}</i>`;
	return `<div class="board">${rows
		.map((r) => {
			const [cold, hot = ''] = r.split('|');
			return `<div>${[...(cold + hot).padEnd(columns)].map((l, i) => cell(l, i >= cold.length)).join('')}</div>`;
		})
		.join('')}</div>`;
};

const dir = mkdtempSync(join(tmpdir(), 'brand-'));

function draw(file, width, height, css, body) {
	const page = join(dir, 'page.html');
	writeFileSync(
		page,
		`<!doctype html><meta charset="utf-8"><style>
@font-face { font-family: Archivo; font-weight: 100 900; font-stretch: 62% 125%; src: url(data:font/woff2;base64,${font}) }
* { box-sizing: border-box; margin: 0 }
body { width: ${width}px; height: ${height}px; overflow: hidden; color: ${INK}; font-family: Archivo; }
svg { display: block }
h1 { font-weight: 650; letter-spacing: -0.045em; line-height: 1.02 }
.board { padding: 14px; border-radius: 8px; background: ${INK} }
.board div { display: flex; margin-bottom: 3px }
.board div:last-child { margin: 0 }
.board i { flex: none; margin-right: 2px; border-radius: 2px; background: linear-gradient(${INK}, ${INK}) 0 50% / 100% 1px no-repeat #252523; color: #efeee9; font-style: normal; font-weight: 650; font-stretch: 80%; text-align: center; white-space: pre }
${css}</style>${body}`,
	);
	execFileSync(
		CHROME,
		['--headless=new', `--user-data-dir=${join(dir, 'profile')}`, '--no-first-run', '--hide-scrollbars', '--default-background-color=00000000', '--virtual-time-budget=1500', `--window-size=${width},${height}`, `--screenshot=${site + file}`, `file://${page}`],
		{ stdio: 'ignore', timeout: 30_000 },
	);
	console.log(file);
}

const name = (size, color = INK) => `<div class="name" style="display:flex;align-items:center;gap:${size * 0.28}px;font-size:${size * 0.86}px;font-weight:650;letter-spacing:-0.04em;line-height:1">${mark(size, color)}streamgres</div>`;

try {
	// What a chat or a social site shows next to a link: 1200 × 630.
	draw(
		'public/share.png', 1200, 630,
		`body { display: flex; flex-direction: column; justify-content: space-between; padding: 52px 56px; background: ${SIGN} } h1 { font-size: 82px }`,
		`${name(48)}<h1>Live queries on the<br>PostgreSQL you already run</h1>${board(['15:50 214 OSLO           |B7  BOARDING', '16:15 226 OSAKA          B7  ON TIME', '16:25 230 BOGOTA         B3  ON TIME'], 1060, 38)}`,
	);
	// README banner: 1600 × 400, drawn to be shown at half that.
	draw(
		'brand/banner.png', 1600, 400,
		`body { display: grid; grid-template-columns: auto 760px; align-items: center; justify-content: space-between; padding: 0 72px; background: ${SIGN} }`,
		`${name(104)}${board(['214 OSLO     |B7  BOARDING', '226 OSAKA    B7  ON TIME', '230 BOGOTA   B3  ON TIME'], 732, 25)}`,
	);
	// Discord rounds the icon to a circle, so the mark keeps clear of the corners.
	draw('brand/discord-icon.png', 512, 512, `body { display: grid; place-items: center; background: ${SIGN} }`, mark(256, INK));
	// Stickers: 640 × 640, clear around the cut line.
	const sticker = (file, art, words, dark) =>
		draw(
			`brand/${file}.png`, 640, 640,
			`body { padding: 16px } main { display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 44px; height: 608px; border: 14px solid #fff; border-radius: 72px; background: ${dark ? INK : SIGN}; color: ${dark ? SIGN : INK} } p { font-size: 54px; font-weight: 700; letter-spacing: -0.04em; line-height: 1.05; text-align: center }`,
			`<main>${art}<p>${words}</p></main>`,
		);
	sticker('sticker-mark', mark(304, INK), 'streamgres', false);
	sticker('sticker-ghost', icon('lost', 315), '0 rows', true);
	sticker('sticker-poll', icon('hourglass', 315), 'Stop polling', false);
	sticker('sticker-live', icon('monitor', 315), 'Still current', true);
} finally {
	rmSync(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
}
