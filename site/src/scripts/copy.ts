// One behaviour for every copy button: copy, say so, and let the button's icon
// turn into a tick square by square, then back.

import { build } from './pixel';

const BACK = 2000;

/** `text` may be a promise: Safari copies only while the click is handled. */
async function put(text: string | Promise<string>) {
	if (typeof text === 'string' || typeof ClipboardItem === 'undefined') return navigator.clipboard.writeText(await text);
	const blob = text.then((t) => new Blob([t], { type: 'text/plain' }));
	return navigator.clipboard.write([new ClipboardItem({ 'text/plain': blob })]);
}

export function copyButton(button: HTMLElement, text: () => string | Promise<string>, failed = 'Copy failed') {
	const label = button.querySelector('span')!;
	const icon = button.querySelector<SVGPathElement>('path[data-then]');
	const name = label.textContent!;
	const first = icon?.getAttribute('d') ?? '';
	const draw = (d: string) => {
		if (!icon) return;
		icon.dataset.whole = d;
		icon.setAttribute('d', d);
		build(icon, 300);
	};
	let reset: number | undefined;
	button.addEventListener('click', async () => {
		try {
			await put(text());
			label.textContent = 'Copied';
			draw(icon?.dataset.then ?? '');
		} catch {
			label.textContent = failed;
		}
		clearTimeout(reset);
		reset = window.setTimeout(() => {
			label.textContent = name;
			if (icon?.dataset.whole !== first) draw(first);
		}, BACK);
	});
}
