// Moves the split-flap boards drawn by src/components/Flaps.astro. A flap turns
// only when its own letter changes; asking for the letter it already shows does
// nothing.

const DRUM = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789';
const still = matchMedia('(prefers-reduced-motion: reduce)');
const wait = (ms: number) => new Promise((done) => setTimeout(done, ms));

class Flap {
	private top: HTMLElement;
	private bottom: HTMLElement;
	private shown: string;
	private want: string;
	private spins = 0; // random letters still to pass on the way
	private busy = false;

	constructor(private el: HTMLElement) {
		this.top = el.querySelector('.t')!;
		this.bottom = el.querySelector('.b')!;
		this.shown = this.want = this.top.textContent || ' ';
	}

	to(ch: string, delay = 0, spins = 3) {
		if (ch === this.want) return;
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
			this.put(this.top, ch);
			this.put(this.bottom, ch);
			this.shown = ch;
			return;
		}
		// A blank and a bar have no letters to pass through.
		this.spins = ch === ' ' || this.el.classList.contains('bar') ? 0 : spins;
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

	private put(half: HTMLElement, ch: string) {
		half.firstElementChild!.textContent = ch;
		half.classList.toggle('on', ch !== ' ');
	}

	// The old top half falls to the middle, then the new bottom half falls on.
	private async flip(ch: string, ms: number) {
		const falling = this.top.cloneNode(true) as HTMLElement;
		const landing = this.bottom.cloneNode(true) as HTMLElement;
		this.put(landing, ch);
		falling.classList.add('moving');
		landing.classList.add('moving');
		this.put(this.top, ch);
		this.el.append(falling);
		await falling.animate(
			[{ transform: 'rotateX(0)' }, { transform: 'rotateX(-90deg)', filter: 'brightness(.5)' }],
			{ duration: ms / 2, easing: 'ease-in' },
		).finished;
		falling.remove();
		this.el.append(landing);
		await landing.animate(
			[{ transform: 'rotateX(90deg)', filter: 'brightness(1.5)' }, { transform: 'rotateX(0)' }],
			{ duration: ms / 2, easing: 'ease-out' },
		).finished;
		this.put(this.bottom, ch);
		landing.remove();
	}
}

type Turn = { wait?: number; gap?: number; spins?: number };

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
	}

	/** Shows one string per column in row `y`. */
	set(y: number, values: string[], { wait = 0, gap = 0, spins }: Turn = {}, label = values.join(' ').trim()) {
		const row = this.rows[y];
		const text = this.widths.map((n, x) => (values[x] ?? '').toUpperCase().slice(0, n).padEnd(n)).join('');
		row.flaps.forEach((flap, x) => flap.to(text[x], wait + x * gap, spins));
		row.label.textContent = label;
	}

	/** Fills the board from the top, as when its rows first arrive. */
	fill() {
		this.rows.forEach((row, y) => row.flaps.forEach((flap, x) => flap.spin(y * 70 + x * 10, 3)));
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
