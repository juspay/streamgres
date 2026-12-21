// Live mini previews for the demo rail, drawn in code: an order book that
// ticks, an arena where fire spreads ring by ring, a mountain being dug, and
// a picture filling in pixel by pixel. Each runs at a low frame rate and
// only while it is on screen.

type Draw = (ctx: CanvasRenderingContext2D, w: number, h: number, t: number) => void;

const HOT = (f: number, a = 1) => {
	const g = Math.round(61 + 93 * f);
	const b = Math.round(139 - 79 * f);
	return `rgba(255,${g},${b},${a})`;
};
const BG = '#070918';
const DIM = 'rgba(238,236,255,0.10)';
const MID = 'rgba(238,236,255,0.28)';

function book(): Draw {
	const levels = 14;
	const bids = Array.from({ length: levels }, () => 0.2 + Math.random() * 0.8);
	const asks = Array.from({ length: levels }, () => 0.2 + Math.random() * 0.8);
	let mid = 46435;
	let flash = 0;
	return (ctx, w, h) => {
		for (let i = 0; i < levels; i++) {
			bids[i] = Math.max(0.08, Math.min(1, bids[i] + (Math.random() - 0.5) * 0.18));
			asks[i] = Math.max(0.08, Math.min(1, asks[i] + (Math.random() - 0.5) * 0.18));
		}
		mid += (Math.random() - 0.5) * 6;
		if (Math.random() < 0.06) flash = 1;
		ctx.fillStyle = BG;
		ctx.fillRect(0, 0, w, h);
		const top = 44;
		const rowH = (h - top - 16) / levels;
		const cx = w / 2;
		ctx.font = '11px JetBrains Mono, monospace';
		ctx.fillStyle = MID;
		ctx.textAlign = 'center';
		ctx.fillText(`BTC  ${mid.toFixed(1)}`, cx, 26);
		for (let i = 0; i < levels; i++) {
			const y = top + i * rowH;
			const bw = bids[i] * (cx - 24);
			const aw = asks[i] * (cx - 24);
			ctx.fillStyle = HOT(0.1, 0.25 + bids[i] * 0.5);
			ctx.fillRect(cx - 4 - bw, y, bw, rowH - 3);
			ctx.fillStyle = HOT(0.9, 0.25 + asks[i] * 0.5);
			ctx.fillRect(cx + 4, y, aw, rowH - 3);
		}
		if (flash > 0) {
			const y = top + 3 * rowH;
			ctx.strokeStyle = `rgba(255,181,71,${flash})`;
			ctx.lineWidth = 1.5;
			ctx.strokeRect(12, y - 2, w - 24, rowH + 1);
			ctx.fillStyle = `rgba(255,181,71,${flash})`;
			ctx.textAlign = 'right';
			ctx.fillText('alert woke', w - 16, y - 6);
			flash = Math.max(0, flash - 0.05);
		}
	};
}

function fire(): Draw {
	const cols = 32;
	let rows = 48;
	let grid: number[] = [];
	const players = Array.from({ length: 6 }, () => ({ x: Math.random() * cols, y: Math.random() * 48 }));
	const ignite = () => {
		const x = Math.floor(Math.random() * cols);
		const y = Math.floor(Math.random() * rows);
		grid[y * cols + x] = 1;
	};
	return (ctx, w, h, t) => {
		const cell = w / cols;
		const r = Math.floor(h / cell);
		if (r !== rows || grid.length === 0) {
			rows = r;
			grid = new Array(cols * rows).fill(0);
		}
		if (t % 18 === 0) ignite();
		const next = grid.slice();
		for (let y = 0; y < rows; y++) {
			for (let x = 0; x < cols; x++) {
				const v = grid[y * cols + x];
				if (v > 0.6) {
					for (const [dx, dy] of [[1, 0], [-1, 0], [0, 1], [0, -1]]) {
						const nx = x + dx;
						const ny = y + dy;
						if (nx >= 0 && ny >= 0 && nx < cols && ny < rows && grid[ny * cols + nx] === 0 && Math.random() < 0.12) {
							next[ny * cols + nx] = 1;
						}
					}
				}
				if (v > 0) next[y * cols + x] = Math.max(-1, v - 0.03);
				if (v < 0) next[y * cols + x] = Math.min(0, v + 0.01);
			}
		}
		grid = next;
		ctx.fillStyle = BG;
		ctx.fillRect(0, 0, w, h);
		for (let y = 0; y < rows; y++) {
			for (let x = 0; x < cols; x++) {
				const v = grid[y * cols + x];
				if (v > 0) ctx.fillStyle = HOT(1 - v, 0.35 + v * 0.65);
				else if (v < 0) ctx.fillStyle = `rgba(238,236,255,${0.03 - v * 0.05})`;
				else ctx.fillStyle = DIM;
				ctx.fillRect(x * cell + 1, y * cell + 1, cell - 2, cell - 2);
			}
		}
		for (const p of players) {
			p.x = Math.max(0, Math.min(cols - 2, p.x + (Math.random() - 0.5) * 0.9));
			p.y = Math.max(0, Math.min(rows - 2, p.y + (Math.random() - 0.5) * 0.9));
			ctx.fillStyle = '#eeecff';
			ctx.fillRect(Math.round(p.x) * cell, Math.round(p.y) * cell, cell * 2 - 1, cell * 2 - 1);
		}
	};
}

function dig(): Draw {
	const cols = 48;
	let rows = 0;
	let blocks: number[] = [];
	let miners: { x: number; y: number }[] = [];
	const reset = (r: number) => {
		rows = r;
		blocks = [];
		for (let y = 0; y < rows; y++) {
			for (let x = 0; x < cols; x++) {
				const surface = Math.round(rows * 0.18 + Math.sin(x / 6) * 3);
				if (y < surface) blocks.push(0);
				else blocks.push(Math.random() < 0.05 ? 3 : y > rows * 0.6 ? 2 : 1);
			}
		}
		miners = Array.from({ length: 7 }, (_, i) => ({ x: Math.floor(((i + 0.5) / 7) * cols), y: Math.round(rows * 0.18) }));
	};
	return (ctx, w, h) => {
		const cell = w / cols;
		const r = Math.floor(h / cell);
		if (r !== rows) reset(r);
		for (const m of miners) {
			const dir = Math.random() < 0.6 ? [0, 1] : Math.random() < 0.5 ? [1, 0] : [-1, 0];
			const nx = Math.max(0, Math.min(cols - 1, m.x + dir[0]));
			const ny = Math.max(0, Math.min(rows - 1, m.y + dir[1]));
			blocks[ny * cols + nx] = 0;
			m.x = nx;
			m.y = ny;
			if (m.y >= rows - 2) reset(rows);
		}
		ctx.fillStyle = BG;
		ctx.fillRect(0, 0, w, h);
		for (let y = 0; y < rows; y++) {
			for (let x = 0; x < cols; x++) {
				const b = blocks[y * cols + x];
				if (b === 0) continue;
				ctx.fillStyle = b === 3 ? HOT(x / cols, 0.95) : b === 2 ? 'rgba(238,236,255,0.18)' : DIM;
				ctx.fillRect(x * cell + 0.5, y * cell + 0.5, cell - 1, cell - 1);
			}
		}
		ctx.fillStyle = '#eeecff';
		for (const m of miners) ctx.fillRect(m.x * cell, m.y * cell, cell, cell);
	};
}

function paint(): Draw {
	const n = 40;
	let filled: (string | null)[] = new Array(n * n).fill(null);
	let order: number[] = [];
	const shuffle = () => {
		order = Array.from({ length: n * n }, (_, i) => i).sort(() => Math.random() - 0.5);
		filled = new Array(n * n).fill(null);
	};
	shuffle();
	const target = (i: number) => {
		const x = i % n;
		const y = Math.floor(i / n);
		const dx = x - n / 2;
		const dy = y - n / 2;
		const d = Math.hypot(dx, dy) / (n / 2);
		const wave = Math.abs(Math.sin((y / n) * Math.PI * 3 + x / 8)) < 0.18;
		if (d < 0.32) return HOT(x / n, 1);
		if (wave) return HOT(1 - y / n, 0.8);
		return `rgba(238,236,255,${0.05 + (1 - d) * 0.08})`;
	};
	let k = 0;
	let hold = 0;
	return (ctx, w, h) => {
		if (k >= order.length) {
			hold += 1;
			if (hold > 40) {
				hold = 0;
				k = 0;
				shuffle();
			}
		} else {
			for (let j = 0; j < 28 && k < order.length; j++, k++) filled[order[k]] = target(order[k]);
		}
		ctx.fillStyle = BG;
		ctx.fillRect(0, 0, w, h);
		const cell = Math.min(w, h) / n;
		const ox = (w - cell * n) / 2;
		const oy = (h - cell * n) / 2;
		for (let i = 0; i < n * n; i++) {
			const c = filled[i];
			if (!c) continue;
			ctx.fillStyle = c;
			ctx.fillRect(ox + (i % n) * cell + 0.5, oy + Math.floor(i / n) * cell + 0.5, cell - 1, cell - 1);
		}
	};
}

const MAKERS: Record<string, () => Draw> = { book, fire, dig, paint };

export function startPreviews() {
	const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
	document.querySelectorAll<HTMLCanvasElement>('canvas[data-preview]').forEach((canvas) => {
		const make = MAKERS[canvas.dataset.preview ?? ''];
		const ctx = canvas.getContext('2d');
		if (!make || !ctx) return;
		const draw = make();
		let w = 0;
		let h = 0;
		const size = () => {
			const dpr = Math.min(window.devicePixelRatio || 1, 2);
			const r = canvas.getBoundingClientRect();
			w = r.width;
			h = r.height;
			canvas.width = w * dpr;
			canvas.height = h * dpr;
			ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
		};
		size();
		window.addEventListener('resize', size);
		let visible = false;
		new IntersectionObserver(([e]) => (visible = e.isIntersecting)).observe(canvas);
		let t = 0;
		draw(ctx, w, h, t);
		if (reduced) return;
		setInterval(() => {
			if (!visible || document.hidden) return;
			t += 1;
			draw(ctx, w, h, t);
		}, 80);
	});
}
