// The benchmark drawn at full size: one dot for each write, all lit within a
// second. It plays each time it comes into view.

const WRITES = 22_500;
const PAPER = '#ffffff';
const OFF = '#e4e2da';
const LIT = '#ff6a13';

export function startDots() {
	const canvas = document.getElementById('dots') as HTMLCanvasElement | null;
	const count = document.getElementById('dots-lit');
	const ctx = canvas?.getContext('2d', { alpha: false });
	if (!canvas || !count || !ctx) return;
	const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
	let rows = 1;
	let step = 1;
	let lit = still ? WRITES : 0;
	let seen = false;

	const paint = (from: number, to: number, colour: string) => {
		ctx.fillStyle = colour;
		for (let i = from; i < to; i++) ctx.fillRect(Math.floor(i / rows) * step, (i % rows) * step, step * 0.62, step * 0.62);
	};
	const redraw = () => {
		ctx.fillStyle = PAPER;
		ctx.fillRect(0, 0, canvas.width, canvas.height);
		paint(lit, WRITES, OFF);
		paint(0, lit, LIT);
	};
	let width = 0;
	new ResizeObserver(() => {
		if (canvas.clientWidth === width) return;
		width = canvas.clientWidth;
		// Whole columns fill the width exactly; the height follows from the rows.
		const shape = innerWidth <= 860 ? 0.84 : 0.21;
		rows = Math.ceil(Math.sqrt(WRITES * shape));
		const cols = Math.ceil(WRITES / rows);
		const scale = Math.min(2, devicePixelRatio || 1);
		canvas.width = width * scale;
		step = canvas.width / (cols - 0.38); // no gap after the last column
		canvas.height = Math.ceil(rows * step);
		canvas.style.height = `${canvas.height / scale}px`;
		redraw();
	}).observe(canvas);
	if (still) return;

	const play = () => {
		lit = 0;
		redraw();
		const start = performance.now();
		const frame = (now: number) => {
			const to = Math.min(WRITES, Math.max(0, Math.round(((now - start) / 1000) * WRITES)));
			paint(lit, to, LIT);
			lit = to;
			count.textContent = lit.toLocaleString('en');
			if (lit < WRITES) requestAnimationFrame(frame);
		};
		requestAnimationFrame(frame);
	};
	new IntersectionObserver(
		([entry]) => {
			if (entry.isIntersecting && !seen) play();
			seen = entry.isIntersecting;
		},
		{ threshold: 0.3 },
	).observe(canvas);
}
