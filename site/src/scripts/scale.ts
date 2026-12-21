// The subscription sphere: up to 10,000 subscriptions as dots on a slowly
// rotating sphere. Each write is a change to one ticket; the dots whose
// results it changes light up. Like the engine, the subscriptions are found
// through value indexes, one lookup per column of the row, however many
// subscriptions there are.

type Ticket = { assignee: number; team: number; customer: number; status: 'open' | 'closed' };
type Pred = { col: 'assignee' | 'team' | 'customer'; value: number; openOnly: boolean };

const MAX = 10000;

export function startScale() {
	const canvas = document.getElementById('scale-canvas') as HTMLCanvasElement | null;
	const ctx = canvas?.getContext('2d');
	const slider = document.getElementById('scale-n') as HTMLInputElement | null;
	if (!canvas || !ctx || !slider) return;
	const out = document.getElementById('scale-n-out');
	const hitOut = document.getElementById('sc-hit');
	const naiveOut = document.getElementById('sc-naive');
	const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

	const preds: Pred[] = Array.from({ length: MAX }, () => {
		const r = Math.random();
		if (r < 0.6) return { col: 'assignee', value: 1 + Math.floor(Math.random() * 2000), openOnly: false };
		if (r < 0.9) return { col: 'team', value: 1 + Math.floor(Math.random() * 200), openOnly: true };
		return { col: 'customer', value: 1 + Math.floor(Math.random() * 1000), openOnly: false };
	});
	const matches = (p: Pred, t: Ticket) => t[p.col] === p.value && (!p.openOnly || t.status === 'open');

	let n = 0;
	let index = new Map<string, number[]>();
	let px = new Float32Array(0);
	let py = new Float32Array(0);
	let pz = new Float32Array(0);
	const build = () => {
		index = new Map();
		px = new Float32Array(n);
		py = new Float32Array(n);
		pz = new Float32Array(n);
		const golden = Math.PI * (3 - Math.sqrt(5));
		for (let i = 0; i < n; i++) {
			const key = `${preds[i].col}:${preds[i].value}`;
			const list = index.get(key);
			if (list) list.push(i);
			else index.set(key, [i]);
			const y = 1 - (2 * (i + 0.5)) / n;
			const r = Math.sqrt(1 - y * y);
			const a = golden * i;
			px[i] = Math.cos(a) * r;
			py[i] = y;
			pz[i] = Math.sin(a) * r;
		}
	};
	const lookup = (t: Ticket) =>
		(['assignee', 'team', 'customer'] as const).flatMap((col) => index.get(`${col}:${t[col]}`) ?? []);

	let w = 0;
	let h = 0;
	const size = () => {
		const dpr = Math.min(window.devicePixelRatio || 1, 2);
		const rect = canvas.getBoundingClientRect();
		w = rect.width;
		h = rect.height;
		canvas.width = w * dpr;
		canvas.height = h * dpr;
		ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
	};

	const lit = new Map<number, number>();
	const setN = () => {
		n = Math.round(10 ** Number(slider.value));
		if (out) out.textContent = n.toLocaleString();
		if (naiveOut) naiveOut.textContent = n.toLocaleString();
		build();
		lit.clear();
	};

	const write = () => {
		const before: Ticket = {
			assignee: 1 + Math.floor(Math.random() * 2000),
			team: 1 + Math.floor(Math.random() * 200),
			customer: 1 + Math.floor(Math.random() * 1000),
			status: Math.random() < 0.7 ? 'open' : 'closed',
		};
		const after = { ...before };
		if (Math.random() < 0.6) after.assignee = 1 + Math.floor(Math.random() * 2000);
		else after.status = before.status === 'open' ? 'closed' : 'open';
		const hits = new Set<number>();
		for (const i of [...lookup(before), ...lookup(after)]) {
			if (matches(preds[i], before) || matches(preds[i], after)) hits.add(i);
		}
		for (const i of hits) lit.set(i, 1);
		if (hitOut) hitOut.textContent = hits.size.toLocaleString();
	};

	let angle = 0;
	const draw = () => {
		ctx.clearRect(0, 0, w, h);
		const R = Math.min(w, h) * 0.44;
		const cx = w * 0.5;
		const cy = h * 0.5;
		const cos = Math.cos(angle);
		const sin = Math.sin(angle);
		const tilt = 0.32;
		const ct = Math.cos(tilt);
		const st = Math.sin(tilt);
		const dot = n > 4000 ? 1.4 : n > 1000 ? 1.9 : 2.6;
		for (let i = 0; i < n; i++) {
			const x = px[i] * cos + pz[i] * sin;
			const z0 = -px[i] * sin + pz[i] * cos;
			const y = py[i] * ct - z0 * st;
			const z = py[i] * st + z0 * ct;
			const front = (z + 1) / 2;
			ctx.fillStyle = `rgba(242,241,247,${0.07 + front * 0.55})`;
			ctx.fillRect(cx + x * R - dot / 2, cy + y * R - dot / 2, dot, dot);
		}
		for (const [i, life] of lit) {
			const x = px[i] * cos + pz[i] * sin;
			const z0 = -px[i] * sin + pz[i] * cos;
			const y = py[i] * ct - z0 * st;
			const z = py[i] * st + z0 * ct;
			const sx = cx + x * R;
			const sy = cy + y * R;
			const front = 0.35 + 0.65 * ((z + 1) / 2);
			const f = (x + 1) / 2;
			const g = Math.round(61 + 93 * f);
			const b = Math.round(139 - 79 * f);
			ctx.strokeStyle = `rgba(255,${g},${b},${life * 0.8 * front})`;
			ctx.lineWidth = 1.5;
			ctx.beginPath();
			ctx.arc(sx, sy, 5 + (1 - life) * 30, 0, Math.PI * 2);
			ctx.stroke();
			ctx.fillStyle = `rgba(255,${g},${b},${Math.min(1, life * 1.5) * front})`;
			ctx.beginPath();
			ctx.arc(sx, sy, 4.5, 0, Math.PI * 2);
			ctx.fill();
			const next = life - 0.008;
			if (next <= 0) lit.delete(i);
			else lit.set(i, next);
		}
		if (!reduced) angle += 0.0025;
	};

	let visible = true;
	new IntersectionObserver(([e]) => (visible = e.isIntersecting)).observe(canvas);
	slider.addEventListener('input', setN);
	window.addEventListener('resize', size);
	size();
	setN();
	write();
	draw();
	setInterval(() => {
		if (visible && !document.hidden) write();
	}, 900);
	if (!reduced) {
		const loop = () => {
			if (visible && !document.hidden) draw();
			requestAnimationFrame(loop);
		};
		requestAnimationFrame(loop);
	} else {
		setInterval(() => visible && draw(), 900);
	}
}
