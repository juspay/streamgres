// Live mini previews drawn in code: an order book that ticks and a mountain
// being dug, in the board's black, white and orange. Each runs at a low frame
// rate and only while it is on screen.

type Draw = (ctx: CanvasRenderingContext2D, w: number, h: number, t: number) => void;

const BG = '#0a0a09';
const SIGN = '#ff6a13';
const FONT = '600 12px "Archivo Variable", Helvetica, Arial, sans-serif';
const WHITE = '#ffffff';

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
		ctx.font = FONT;
		ctx.fillStyle = WHITE;
		ctx.textAlign = 'center';
		ctx.fillText(`BTC  ${mid.toFixed(1)}`, cx, 26);
		ctx.textAlign = 'left';
		ctx.fillStyle = SIGN;
		ctx.fillText('Bid', 16, top - 10);
		ctx.textAlign = 'right';
		ctx.fillStyle = WHITE;
		ctx.fillText('Ask', w - 16, top - 10);
		for (let i = 0; i < levels; i++) {
			const y = top + i * rowH;
			const bw = bids[i] * (cx - 24);
			const aw = asks[i] * (cx - 24);
			ctx.fillStyle = SIGN;
			ctx.fillRect(cx - 4 - bw, y, bw, rowH - 3);
			ctx.fillStyle = '#4a4a45';
			ctx.fillRect(cx + 4, y, aw, rowH - 3);
		}
		if (flash > 0) {
			const y = top + 3 * rowH;
			ctx.strokeStyle = `rgba(255,255,255,${flash})`;
			ctx.lineWidth = 3;
			ctx.strokeRect(12, y - 2, w - 24, rowH + 1);
			ctx.fillStyle = `rgba(255,255,255,${flash})`;
			ctx.textAlign = 'right';
			ctx.fillText('alert woke', w - 16, y - 6);
			flash = Math.max(0, flash - 0.05);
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
				ctx.fillStyle = b === 3 ? SIGN : b === 2 ? '#3a3a36' : '#262623';
				ctx.fillRect(x * cell + 0.5, y * cell + 0.5, cell - 1, cell - 1);
			}
		}
		ctx.fillStyle = WHITE;
		for (const m of miners) ctx.fillRect(m.x * cell, m.y * cell, cell, cell);
	};
}

const initialized = new WeakSet<HTMLCanvasElement>();

const MAKERS: Record<string, () => Draw> = { book, dig };

export function startPreviews() {
	const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
	document.querySelectorAll<HTMLCanvasElement>('canvas[data-preview]').forEach((canvas) => {
		if (initialized.has(canvas)) return;
		const make = MAKERS[canvas.dataset.preview ?? ''];
		const ctx = canvas.getContext('2d');
		if (!make || !ctx) return;
		initialized.add(canvas);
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
		let visible = false;
		new IntersectionObserver(([e]) => (visible = e.isIntersecting)).observe(canvas);
		let t = 0;
		// A canvas with no size (inside a closed dialog) is skipped until it has one.
		// Setting a canvas's size clears it, so it is drawn again at once.
		new ResizeObserver(() => {
			size();
			if (w > 0 && h > 0) draw(ctx, w, h, t);
		}).observe(canvas);
		if (reduced) return;
		setInterval(() => {
			if (!visible || document.hidden || w <= 0 || h <= 0) return;
			t += 1;
			draw(ctx, w, h, t);
		}, 80);
	});
}
