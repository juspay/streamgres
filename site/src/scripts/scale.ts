// The scale field: up to 10,000 subscriptions as dots. Each write is a
// change to one ticket; the dots whose results it changes light up. Like the
// engine, the subscriptions are found through value indexes, one lookup per
// column of the row, however many subscriptions there are.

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
	const build = () => {
		index = new Map();
		for (let i = 0; i < n; i++) {
			const key = `${preds[i].col}:${preds[i].value}`;
			const list = index.get(key);
			if (list) list.push(i);
			else index.set(key, [i]);
		}
	};
	const lookup = (t: Ticket) =>
		(['assignee', 'team', 'customer'] as const).flatMap((col) => index.get(`${col}:${t[col]}`) ?? []);

	let w = 0;
	let h = 0;
	let dpr = 1;
	let cols = 1;
	let cell = 1;
	let ox = 0;
	let oy = 0;
	const base = document.createElement('canvas');
	const bctx = base.getContext('2d')!;
	const pos = (i: number) => [ox + (i % cols) * cell + cell / 2, oy + Math.floor(i / cols) * cell + cell / 2];

	const layout = () => {
		const rect = canvas.getBoundingClientRect();
		dpr = Math.min(window.devicePixelRatio || 1, 2);
		w = rect.width;
		h = rect.height;
		canvas.width = base.width = w * dpr;
		canvas.height = base.height = h * dpr;
		ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
		bctx.setTransform(dpr, 0, 0, dpr, 0, 0);
		const pad = 20;
		const aw = w - pad * 2;
		const ah = h - pad * 2;
		cols = Math.max(1, Math.ceil(Math.sqrt((n * aw) / ah)));
		const rows = Math.ceil(n / cols);
		cell = Math.min(aw / cols, ah / rows);
		ox = (w - cols * cell) / 2;
		oy = (h - rows * cell) / 2;
		bctx.clearRect(0, 0, w, h);
		bctx.fillStyle = 'rgba(238,236,255,0.16)';
		const r = Math.max(0.8, cell * 0.22);
		for (let i = 0; i < n; i++) {
			const [x, y] = pos(i);
			bctx.beginPath();
			bctx.arc(x, y, r, 0, Math.PI * 2);
			bctx.fill();
		}
	};

	const setN = () => {
		n = Math.round(10 ** Number(slider.value));
		if (out) out.textContent = n.toLocaleString();
		if (naiveOut) naiveOut.textContent = n.toLocaleString();
		build();
		layout();
		lit.clear();
	};

	const lit = new Map<number, number>();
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

	const draw = () => {
		ctx.clearRect(0, 0, w, h);
		ctx.drawImage(base, 0, 0, w, h);
		const r = Math.max(4, cell * 0.7);
		for (const [i, life] of lit) {
			const [x, y] = pos(i);
			const f = x / w;
			const g = Math.round(61 + (154 - 61) * f);
			const b = Math.round(139 + (60 - 139) * f);
			const color = `rgba(255,${g},${b},`;
			ctx.strokeStyle = `${color}${life * 0.8})`;
			ctx.lineWidth = 1.5;
			ctx.beginPath();
			ctx.arc(x, y, r + (1 - life) * 28, 0, Math.PI * 2);
			ctx.stroke();
			ctx.fillStyle = `${color}${Math.min(1, life * 1.4)})`;
			ctx.beginPath();
			ctx.arc(x, y, r * (0.6 + life * 0.4), 0, Math.PI * 2);
			ctx.fill();
			const next = life - 0.009;
			if (next <= 0) lit.delete(i);
			else lit.set(i, next);
		}
	};

	let visible = true;
	new IntersectionObserver(([e]) => (visible = e.isIntersecting)).observe(canvas);
	slider.addEventListener('input', setN);
	window.addEventListener('resize', layout);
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
