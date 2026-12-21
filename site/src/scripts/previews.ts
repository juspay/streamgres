// Live mini previews for the demo rail, drawn in code: an order book that
// ticks, an arena where fire spreads ring by ring, a mountain being dug, and
// a picture filling in pixel by pixel. Each runs at a low frame rate and
// only while it is on screen.

type Draw = (ctx: CanvasRenderingContext2D, w: number, h: number, t: number) => void;

const HOT = (f: number, a = 1) => {
	const r = Math.round(113 + 134 * f);
	const g = Math.round(149 + 100 * f);
	const b = Math.round(226 + 29 * f);
	return `rgba(${r},${g},${b},${a})`;
};
const BG = '#090a11';
const DIM = 'rgba(230,238,255,0.10)';
const MID = 'rgba(230,238,255,0.28)';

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
		ctx.font = '11px "Geist Mono", ui-monospace, monospace';
		ctx.fillStyle = MID;
		ctx.textAlign = 'center';
		ctx.fillText(`BTC  ${mid.toFixed(1)}`, cx, 26);
		ctx.textAlign = 'left';
		ctx.fillStyle = 'rgba(79,214,156,.8)';
		ctx.fillText('BID', 16, top - 10);
		ctx.textAlign = 'right';
		ctx.fillStyle = 'rgba(255,117,128,.85)';
		ctx.fillText('ASK', w - 16, top - 10);
		for (let i = 0; i < levels; i++) {
			const y = top + i * rowH;
			const bw = bids[i] * (cx - 24);
			const aw = asks[i] * (cx - 24);
			ctx.fillStyle = `rgba(79,214,156,${0.2 + bids[i] * 0.52})`;
			ctx.fillRect(cx - 4 - bw, y, bw, rowH - 3);
			ctx.fillStyle = `rgba(255,117,128,${0.2 + asks[i] * 0.52})`;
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
				if (v > 0) {
					const heat = Math.max(0, Math.min(1, v));
					ctx.fillStyle = `rgba(255,${Math.round(118 + 105 * (1 - heat))},${Math.round(58 + 18 * (1 - heat))},${0.28 + heat * 0.72})`;
				}
				else if (v < 0) ctx.fillStyle = `rgba(230,238,255,${0.03 - v * 0.05})`;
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
				ctx.fillStyle = b === 3 ? HOT(x / cols, 0.95) : b === 2 ? 'rgba(230,238,255,0.18)' : DIM;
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
		return `rgba(230,238,255,${0.05 + (1 - d) * 0.08})`;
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

const MONO = '11px "Geist Mono", ui-monospace, monospace';
const TITLES = ['login timeout', 'export CSV', 'dark mode', 'flaky test', 'slow search', 'invoice PDF', 'rate limit', 'cache miss'];
const initialized = new WeakSet<HTMLCanvasElement>();

// Live queries: a result whose rows enter at the top and change in place.
function live(): Draw {
	let next = 1048;
	const rows = Array.from({ length: 7 }, (_, i) => ({ id: next - i, title: TITLES[i % TITLES.length], flash: 0, kind: 'a' }));
	return (ctx, w, h, t) => {
		if (t % 22 === 0) {
			next += 1;
			rows.unshift({ id: next, title: TITLES[next % TITLES.length], flash: 1, kind: 'a' });
			rows.pop();
		} else if (t % 22 === 11) {
			const r = rows[2 + Math.floor(Math.random() * 4)];
			r.flash = 1;
			r.kind = 'u';
		}
		ctx.fillStyle = BG;
		ctx.fillRect(0, 0, w, h);
		ctx.font = MONO;
		ctx.textAlign = 'left';
		ctx.fillStyle = 'rgba(164,169,255,0.9)';
		ctx.fillText('SELECT * FROM tickets', 16, 26);
		ctx.fillText('ORDER BY id DESC LIMIT 7', 16, 42);
		const top = 64;
		const rh = (h - top - 12) / rows.length;
		rows.forEach((r, i) => {
			const y = top + i * rh;
			if (r.flash > 0) {
				ctx.fillStyle = r.kind === 'a' ? `rgba(255,122,89,${r.flash * 0.25})` : `rgba(255,181,71,${r.flash * 0.22})`;
				ctx.fillRect(8, y + 2, w - 16, rh - 4);
				r.flash = Math.max(0, r.flash - 0.04);
			}
			ctx.fillStyle = '#f7f9ff';
			ctx.fillText(`#${r.id}`, 16, y + rh / 2 + 4);
			ctx.fillStyle = 'rgba(247,249,255,0.55)';
			ctx.fillText(r.title, 64, y + rh / 2 + 4);
		});
	};
}

// Routing: a grid of subscriptions; each write lights only a few.
function route(): Draw {
	const cols = 14;
	const lit = new Map<number, number>();
	let pulse = 0;
	return (ctx, w, h, t) => {
		if (t % 14 === 0) {
			pulse = 1;
			const k = 2 + Math.floor(Math.random() * 3);
			for (let i = 0; i < k; i++) lit.set(Math.floor(Math.random() * cols * cols), 1);
		}
		ctx.fillStyle = BG;
		ctx.fillRect(0, 0, w, h);
		const pad = 24;
		const cell = (Math.min(w, h) - pad * 2) / cols;
		for (let y = 0; y < cols; y++) {
			for (let x = 0; x < cols; x++) {
				const i = y * cols + x;
				const life = lit.get(i) ?? 0;
				const cxp = pad + x * cell + cell / 2;
				const cyp = pad + y * cell + cell / 2;
				if (life > 0) {
					ctx.fillStyle = HOT(x / cols, 0.3 + life * 0.7);
					ctx.fillRect(cxp - cell * 0.32, cyp - cell * 0.32, cell * 0.64, cell * 0.64);
					const next = life - 0.025;
					if (next <= 0) lit.delete(i);
					else lit.set(i, next);
				} else {
					ctx.fillStyle = DIM;
					ctx.fillRect(cxp - 2, cyp - 2, 4, 4);
				}
			}
		}
		if (pulse > 0) {
			ctx.font = MONO;
			ctx.fillStyle = `rgba(255,122,89,${pulse})`;
			ctx.fillText(`write → ${lit.size} of ${cols * cols}`, pad, h - 8);
			pulse = Math.max(0, pulse - 0.02);
		}
	};
}

// Windows: five live rows over a dimmed buffer; the top row leaves and the
// buffer moves up, until it runs dry and a read refills it.
function win(): Draw {
	let rows = Array.from({ length: 10 }, (_, i) => 90 - i);
	let next = 80;
	let read = 0;
	return (ctx, w, h, t) => {
		if (t % 20 === 0) {
			rows.shift();
			if (rows.length <= 5) {
				rows = [...rows, ...Array.from({ length: 10 - rows.length }, () => next--)];
				read = 1;
			}
		}
		ctx.fillStyle = BG;
		ctx.fillRect(0, 0, w, h);
		ctx.font = MONO;
		const rh = (h - 40) / 11;
		rows.forEach((id, i) => {
			const y = 14 + i * rh + (i >= 5 ? rh * 0.5 : 0);
			const liveRow = i < 5;
			ctx.fillStyle = liveRow ? 'rgba(247,249,255,0.06)' : 'transparent';
			ctx.fillRect(12, y, w - 24, rh - 4);
			ctx.fillStyle = liveRow ? '#f7f9ff' : 'rgba(247,249,255,0.32)';
			ctx.fillText(`#${id}`, 20, y + rh / 2 + 2);
			ctx.fillStyle = liveRow ? 'rgba(247,249,255,0.55)' : 'rgba(247,249,255,0.2)';
			ctx.fillText(liveRow ? 'open' : 'buffer', w - 70, y + rh / 2 + 2);
		});
		const fy = 14 + 10 * rh + rh * 0.5;
		ctx.setLineDash([4, 4]);
		ctx.strokeStyle = 'rgba(255,122,89,0.6)';
		ctx.beginPath();
		ctx.moveTo(12, fy);
		ctx.lineTo(w - 12, fy);
		ctx.stroke();
		ctx.setLineDash([]);
		ctx.fillStyle = read > 0 ? `rgba(255,122,89,${0.4 + read * 0.6})` : 'rgba(255,122,89,0.55)';
		ctx.fillText(read > 0 ? 'read from postgres' : 'frontier', 14, fy + 16);
		read = Math.max(0, read - 0.02);
	};
}

// Joins: a ticket and its comments; comments arrive along the edge.
function join(): Draw {
	const kids = [1, 1, 0, 0];
	let travel = -1;
	let target = 2;
	return (ctx, w, h, t) => {
		if (t % 26 === 0) {
			target = kids.findIndex((k) => k === 0);
			if (target < 0) {
				kids.fill(0);
				kids[0] = 1;
				target = 1;
			}
			travel = 0;
		}
		ctx.fillStyle = BG;
		ctx.fillRect(0, 0, w, h);
		ctx.font = MONO;
		const px = w / 2;
		const py = 46;
		ctx.strokeStyle = 'rgba(247,249,255,0.2)';
		ctx.fillStyle = 'rgba(247,249,255,0.06)';
		ctx.fillRect(px - 60, py - 18, 120, 36);
		ctx.strokeRect(px - 60, py - 18, 120, 36);
		ctx.fillStyle = '#f7f9ff';
		ctx.textAlign = 'center';
		ctx.fillText('ticket #12', px, py + 4);
		const slotY = (i: number) => 110 + i * ((h - 130) / 4);
		for (let i = 0; i < 4; i++) {
			const y = slotY(i);
			ctx.strokeStyle = kids[i] ? 'rgba(255,122,89,0.45)' : 'rgba(247,249,255,0.08)';
			ctx.beginPath();
			ctx.moveTo(px, py + 18);
			ctx.lineTo(px, y - 14);
			ctx.lineTo(w * 0.28, y - 14);
			ctx.stroke();
			ctx.fillStyle = kids[i] ? 'rgba(255,122,89,0.12)' : 'rgba(247,249,255,0.03)';
			ctx.fillRect(w * 0.28, y - 28, w * 0.6, 28);
			ctx.fillStyle = kids[i] ? '#f7f9ff' : 'rgba(247,249,255,0.2)';
			ctx.textAlign = 'left';
			ctx.fillText(kids[i] ? `comment · #12` : '·', w * 0.28 + 10, y - 10);
			ctx.textAlign = 'center';
		}
		if (travel >= 0 && target >= 0) {
			travel = Math.min(1, travel + 0.06);
			const y = slotY(target) - 14;
			const len = y - (py + 18) + (px - w * 0.28);
			const d = travel * len;
			const down = y - (py + 18);
			const x = d < down ? px : px - (d - down);
			const yy = d < down ? py + 18 + d : y;
			ctx.fillStyle = '#f7f9ff';
			ctx.beginPath();
			ctx.arc(x, yy, 4, 0, Math.PI * 2);
			ctx.fill();
			if (travel >= 1) {
				kids[target] = 1;
				travel = -1;
			}
		}
		ctx.textAlign = 'left';
	};
}

// One position: commits scroll past along the WAL; the engine's position
// advances with them.
function lsn(): Draw {
	let base = 0x16b3a20;
	const commits: { x: number; lsn: number }[] = [];
	return (ctx, w, h, t) => {
		if (t % 9 === 0) {
			base += 0x80 + Math.floor(Math.random() * 0x600);
			commits.push({ x: -20, lsn: base });
		}
		ctx.fillStyle = BG;
		ctx.fillRect(0, 0, w, h);
		ctx.font = MONO;
		const line = h * 0.42;
		const head = w * 0.7;
		ctx.fillStyle = 'rgba(247,249,255,0.12)';
		ctx.fillRect(0, line, w, 1);
		for (let x = (t * 2) % 24; x < w; x += 24) ctx.fillRect(x, line - 3, 1, 6);
		let pos = 0;
		for (const c of commits) {
			c.x += 2.2;
			const passed = c.x >= head;
			if (passed) pos = Math.max(pos, c.lsn);
			ctx.fillStyle = passed ? 'rgba(247,249,255,0.35)' : HOT(Math.min(1, c.x / head), 1);
			ctx.fillRect(c.x - 3, line - 8, 6, 16);
		}
		while (commits.length && commits[0].x > w + 20) commits.shift();
		ctx.strokeStyle = '#a9c3ff';
		ctx.beginPath();
		ctx.moveTo(head, line - 34);
		ctx.lineTo(head, line + 34);
		ctx.stroke();
		ctx.fillStyle = '#a9c3ff';
		ctx.textAlign = 'center';
		ctx.fillText('engine', head, line - 42);
		ctx.fillStyle = '#f7f9ff';
		ctx.fillText(pos ? `0/${pos.toString(16).toUpperCase()}` : '0/16B3A20', head, line + 54);
		ctx.fillStyle = 'rgba(247,249,255,0.4)';
		ctx.textAlign = 'left';
		ctx.fillText('wal · commit order', 14, h - 16);
	};
}

const MAKERS: Record<string, () => Draw> = { book, fire, dig, paint, live, route, win, join, lsn };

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
