// "What to use it for": the chosen use plays its writes while it is on screen.

import { guides, uses } from '../data/uses';
import { build } from './pixel';

const EVERY = 1700;

export function startUses() {
	const find = (id: string) => document.getElementById(id);
	const panel = find('use');
	const sql = find('use-sql');
	const app = find('use-app');
	const say = find('use-say');
	const guide = find('use-guide') as HTMLAnchorElement | null;
	const pause = find('use-pause');
	if (!panel || !sql || !app || !say || !guide || !pause) return;
	const picks = [...document.querySelectorAll<HTMLButtonElement>('[data-use]')];
	let playing = !matchMedia('(prefers-reduced-motion: reduce)').matches;
	let use = uses[0];
	let frame = 0;

	const draw = () => (app.innerHTML = use.frames[frame]);
	const label = () => (pause.textContent = playing ? 'Pause' : 'Play');
	label();
	pause.hidden = false;
	pause.addEventListener('click', () => {
		playing = !playing;
		label();
	});
	picks.forEach((pick, i) =>
		pick.addEventListener('click', () => {
			use = uses[i];
			frame = 0;
			picks.forEach((p) => p.setAttribute('aria-pressed', String(p === pick)));
			sql.textContent = use.sql;
			say.textContent = use.say;
			guide.textContent = guides[use.runs].text;
			guide.href = guides[use.runs].href;
			draw();
			const icon = pick.querySelector('path');
			if (icon) build(icon);
		}),
	);

	let seen = false;
	new IntersectionObserver(([entry]) => (seen = entry.isIntersecting)).observe(panel);
	setInterval(() => {
		if (!playing || !seen || document.hidden) return;
		frame = (frame + 1) % use.frames.length;
		draw();
	}, EVERY);
}
