// "What to use it for": picking a use turns the board to its query, then plays
// the use's writes once, so the board shows what a change does and then rests.

import { LINES, sides } from '../data/uses';
import { Board, whenSeen } from './flaps';

const REST = 2400; // between one write and the next

export function startUses() {
	const section = document.getElementById('uses');
	const root = document.getElementById('use-board');
	const write = document.getElementById('use-write');
	if (!section || !root || !write) return;
	const board = new Board(root);
	const uses = sides.flatMap((side) => side.uses);
	const picks = [...section.querySelectorAll<HTMLButtonElement>('[data-use]')];
	const words = [...section.querySelectorAll<HTMLElement>('[data-for]')];
	let timer = 0;

	const show = (rows: string[][]) => {
		for (let y = 0; y < LINES; y++) board.set(y, rows[y] ?? ['', ''], { spins: 1 });
	};
	const play = (id: string) => {
		clearTimeout(timer);
		const use = uses.find((u) => u.id === id)!;
		for (const pick of picks) pick.setAttribute('aria-pressed', String(pick.dataset.use === id));
		for (const word of words) word.classList.toggle('on', word.dataset.for!.split(' ').includes(id));
		show(use.rows);
		write.textContent = '';
		let next = 0;
		const step = () => {
			const change = use.writes[next++];
			write.textContent = change.sql;
			show(change.rows);
			if (next < use.writes.length) timer = window.setTimeout(step, REST);
		};
		timer = window.setTimeout(step, REST);
	};

	let touched = false;
	for (const pick of picks) {
		pick.addEventListener('click', () => {
			touched = true;
			play(pick.dataset.use!);
		});
	}
	whenSeen(root, () => {
		if (!touched) play(uses[0].id);
	});
}
