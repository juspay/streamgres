// Moves the split-flap board drawn by src/components/Flaps.astro. A flap turns
// only when its own letter changes; asking for the letter it already shows does
// nothing.

const DRUM = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789';
const still = matchMedia('(prefers-reduced-motion: reduce)');
const wait = (ms: number) => new Promise((done) => setTimeout(done, ms));

class Flap {
	private face: Text;
	private shown: string;
	private want: string;
	private spins = 0; // random letters still to pass on the way
	private busy = false;

	constructor(private el: HTMLElement) {
		this.face = el.firstChild as Text;
		this.shown = this.want = this.face.data || ' ';
	}

	/** With `hot`, a letter that changes is marked until someone clears it. */
	to(ch: string, delay = 0, spins = 3, hot = false) {
		if (ch === this.want) return;
		if (hot) this.el.classList.add('hot');
		this.turn(ch, delay, spins);
	}

	/** Spins and lands on the same letter: a board filling up. */
	spin(delay: number, spins: number) {
		if (this.want !== ' ') this.turn(this.want, delay, spins);
	}

	private turn(ch: string, delay: number, spins: number) {
		this.want = ch;
		if (still.matches || document.hidden) {
			this.spins = 0;
			this.face.data = ch;
			this.shown = ch;
			return;
		}
		// A blank has no letters to pass through.
		this.spins = ch === ' ' ? 0 : spins;
		if (!this.busy) void this.run(delay);
	}

	private async run(delay: number) {
		this.busy = true;
		if (delay) await wait(delay);
		while (this.spins > 0 || this.shown !== this.want) {
			const last = this.spins <= 0;
			this.spins--;
			const ch = last ? this.want : DRUM[Math.floor(Math.random() * DRUM.length)];
			await this.flip(ch, last ? 130 : 64);
			this.shown = ch;
		}
		this.busy = false;
	}

	/** One half of the flap, showing `ch`. It exists only while the flap turns. */
	private half(side: 't' | 'b', ch: string) {
		const half = document.createElement('i');
		half.className = side;
		half.append(document.createElement('b'));
		half.firstElementChild!.textContent = ch;
		return half;
	}

	// The new letter goes underneath. The old top half falls to the middle, then
	// the new bottom half falls over the old one.
	private async flip(ch: string, ms: number) {
		const old = this.half('b', this.shown);
		const falling = this.half('t', this.shown);
		this.face.data = ch;
		this.el.append(old, falling);
		await falling.animate(
			[{ transform: 'perspective(300px) rotateX(0)' }, { transform: 'perspective(300px) rotateX(-90deg)' }],
			{ duration: ms / 2, easing: 'ease-in', fill: 'forwards' },
		).finished;
		const landing = this.half('b', ch);
		falling.replaceWith(landing);
		await landing.animate(
			[{ transform: 'perspective(300px) rotateX(90deg)' }, { transform: 'perspective(300px) rotateX(0)' }],
			{ duration: ms / 2, easing: 'ease-out' },
		).finished;
		old.remove();
		landing.remove();
	}
}

type Turn = { gap?: number; spins?: number; hot?: boolean };

export class Board {
	readonly rows: { el: HTMLElement; label: HTMLElement; flaps: Flap[] }[];
	private widths: number[];

	constructor(readonly root: HTMLElement) {
		this.widths = root.dataset.cols!.split(',').map(Number);
		this.rows = [...root.querySelectorAll<HTMLElement>('.flap-row')].map((el) => ({
			el,
			label: el.querySelector<HTMLElement>('.sr-only')!,
			flaps: [...el.querySelectorAll<HTMLElement>('.flap')].map((flap) => new Flap(flap)),
		}));
		// The stylesheet sizes flaps from their board. Browsers work that out again
		// for the whole board at every flip, so a moving board is given the same
		// sizes in pixels, renewed when the board itself changes size.
		new ResizeObserver(([entry]) => {
			const width = entry.contentRect.width;
			if (!width) return;
			const count = Number(getComputedStyle(root).getPropertyValue('--count'));
			const height = this.rows[0].el.getBoundingClientRect().height;
			root.style.setProperty('--lock-w', `${width / (count || this.widths.reduce((a, b) => a + b))}px`);
			root.style.setProperty('--lock-h', `${height}px`);
			root.classList.add('locked');
		}).observe(root);
	}

	/** Shows one string per column in row `y`. */
	set(y: number, values: string[], { gap = 0, spins, hot }: Turn = {}, label = values.join(' ').trim()) {
		const row = this.rows[y];
		const text = this.widths.map((n, x) => (values[x] ?? '').toUpperCase().slice(0, n).padEnd(n)).join('');
		row.flaps.forEach((flap, x) => flap.to(text[x], x * gap, spins, hot));
		row.label.textContent = label;
	}

	/** Fills the board from the top, as when its rows first arrive. */
	fill() {
		this.rows.forEach((row, y) => row.flaps.forEach((flap, x) => flap.spin(y * 70 + x * 10, 2)));
	}
}

/** Runs `then` once, when `el` is well inside the window. */
export function whenSeen(el: Element, then: () => void) {
	const watch = new IntersectionObserver(
		([entry]) => {
			if (!entry.isIntersecting) return;
			watch.disconnect();
			then();
		},
		{ threshold: 0.3 },
	);
	watch.observe(el);
}
