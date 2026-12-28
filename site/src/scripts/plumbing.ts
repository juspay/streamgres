// "Delete the plumbing": when the section comes into view, the old code is struck
// out line by line while a counter runs to zero, then the new code arrives. The
// tabs show one way to use Streamgres each.

import { whenSeen } from './flaps';

const LINE = 75; // between one struck line and the next; site.css uses it too

export function startPlumbing() {
	const section = document.getElementById('replaces');
	const left = document.getElementById('lines-left');
	const copy = document.getElementById('way-copy');
	if (!section || !left || !copy) return;

	const tabs = [...section.querySelectorAll<HTMLButtonElement>('[role=tab]')];
	const panel = (tab: HTMLElement) => document.getElementById(tab.getAttribute('aria-controls')!)!;
	const choose = (tab: HTMLButtonElement) => {
		for (const t of tabs) {
			t.setAttribute('aria-selected', String(t === tab));
			t.tabIndex = t === tab ? 0 : -1;
			panel(t).hidden = t !== tab;
		}
	};
	tabs.forEach((tab, i) => {
		tab.addEventListener('click', () => choose(tab));
		tab.addEventListener('keydown', (event) => {
			const to = { ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: tabs.length - 1 }[event.key];
			if (to === undefined) return;
			event.preventDefault();
			const target = tabs[(to + tabs.length) % tabs.length];
			choose(target);
			target.focus();
		});
	});
	copy.addEventListener('click', async () => {
		const code = panel(tabs.find((tab) => tab.tabIndex === 0)!).querySelector('pre')!;
		try {
			await navigator.clipboard.writeText(code.textContent!);
			copy.textContent = 'Copied';
		} catch {
			copy.textContent = 'Select to copy';
		}
		setTimeout(() => (copy.textContent = 'Copy'), 1600);
	});

	// Without motion the page keeps its finished state, as built.
	if (matchMedia('(prefers-reduced-motion: reduce)').matches) return;
	const total = section.querySelectorAll('.old .cut').length;
	const show = (n: number) => (left.textContent = `${n} lines`);
	section.classList.add('waiting');
	show(total);
	whenSeen(section.querySelector('.compare')!, () => {
		section.classList.remove('waiting');
		let n = total;
		const timer = setInterval(() => {
			show(--n);
			if (n === 0) clearInterval(timer);
		}, LINE);
	});
}
