// The hero router: a simulated `tickets` table, a stream of writes, and six
// subscriptions. Each write is routed with the rule Streamgres uses: a
// subscription receives a delta only when the row entered, left or changed
// inside its result. Visitors can commit writes themselves.

type Row = { id: number; title: string; status: 'open' | 'closed'; team: 1 | 2 | 3; prio: 'low' | 'high' };
type Kind = 'add' | 'del' | 'upd';
type Op = 'insert' | 'update' | 'delete';
type Write = { sql: string; before?: Row; after?: Row };

const SVG = 'http://www.w3.org/2000/svg';
export const TITLES = [
	'login timeout', 'export to CSV', 'dark mode', 'flaky test', 'slow search', 'invoice PDF',
	'webhook retry', 'SSO redirect', 'rate limit', 'mobile layout', 'cache miss', 'audit log',
	'billing email', 'upload fails', 'typo in docs', 'memory leak', 'sort order', 'push token',
];
const SUBS: { label: string; pred: (r: Row) => boolean }[] = [
	{ label: "status='open' AND team=3", pred: (r) => r.status === 'open' && r.team === 3 },
	{ label: "prio='high'", pred: (r) => r.prio === 'high' },
	{ label: 'team=1', pred: (r) => r.team === 1 },
	{ label: "status='closed'", pred: (r) => r.status === 'closed' },
	{ label: "status='open' AND prio='high'", pred: (r) => r.status === 'open' && r.prio === 'high' },
	{ label: "team=2 AND prio='low'", pred: (r) => r.team === 2 && r.prio === 'low' },
];
const COLORS: Record<Kind, string> = { add: 'var(--add)', del: 'var(--del)', upd: 'var(--upd)' };
const SIGN: Record<Kind, string> = { add: '+', del: '−', upd: '~' };

const rand = <T>(xs: readonly T[]): T => xs[Math.floor(Math.random() * xs.length)];
const el = (tag: string, attrs: Record<string, string | number> = {}) => {
	const node = document.createElementNS(SVG, tag);
	for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, String(v));
	return node;
};
const hex = (n: number) => n.toString(16).toUpperCase();

export function start() {
	const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
	const table = new Map<number, Row>();
	let nextId = 1;
	let lsn = 0x16b3a20;

	const newRow = (): Row => ({
		id: nextId++,
		title: rand(TITLES),
		status: Math.random() < 0.7 ? 'open' : 'closed',
		team: rand([1, 2, 3] as const),
		prio: Math.random() < 0.35 ? 'high' : 'low',
	});
	for (let i = 0; i < 30; i++) {
		const r = newRow();
		table.set(r.id, r);
	}

	const nextWrite = (op?: Op): Write => {
		const pick = op ?? (Math.random() < 0.4 || table.size < 20 ? 'insert' : Math.random() < 0.8 ? 'update' : 'delete');
		if (pick === 'insert' || table.size === 0) {
			const r = newRow();
			table.set(r.id, r);
			return { sql: `INSERT #${r.id} team=${r.team}`, after: r };
		}
		const before = rand([...table.values()]);
		if (pick === 'update') {
			const after = { ...before };
			const field = rand(['status', 'status', 'prio', 'team'] as const);
			if (field === 'status') after.status = before.status === 'open' ? 'closed' : 'open';
			if (field === 'prio') after.prio = before.prio === 'high' ? 'low' : 'high';
			if (field === 'team') after.team = rand(([1, 2, 3] as const).filter((t) => t !== before.team));
			table.set(after.id, after);
			const val = field === 'team' ? after.team : `'${after[field]}'`;
			return { sql: `UPDATE #${after.id} ${field}=${val}`, before, after };
		}
		table.delete(before.id);
		return { sql: `DELETE #${before.id}`, before };
	};

	const route = (w: Write, pred: (r: Row) => boolean): Kind | null => {
		const was = !!w.before && pred(w.before);
		const is = !!w.after && pred(w.after);
		if (was && is) return 'upd';
		if (is) return 'add';
		if (was) return 'del';
		return null;
	};

	const router = setupRouter(reduced);
	let writes = 0;
	let deltas = 0;
	let untouched = 0;
	const stWrites = document.getElementById('st-writes');
	const stDeltas = document.getElementById('st-deltas');
	const stSkip = document.getElementById('st-skip');

	const commit = (op?: Op) => {
		const w = nextWrite(op);
		lsn += 0x40 + Math.floor(Math.random() * 0x400);
		const hits = SUBS.map((s) => route(w, s.pred));
		const touched = hits.filter(Boolean).length;
		router?.send(w.sql, `0/${hex(lsn)}`, hits, () => {
			writes += 1;
			deltas += touched;
			untouched += SUBS.length - touched;
			if (stWrites) stWrites.textContent = writes.toLocaleString();
			if (stDeltas) stDeltas.textContent = deltas.toLocaleString();
			if (stSkip) stSkip.textContent = `${(untouched / writes).toFixed(1)} of ${SUBS.length}`;
		});
	};

	let auto = !reduced;
	const autoBtn = document.getElementById('auto');
	const setAuto = (on: boolean) => {
		auto = on;
		if (autoBtn) {
			autoBtn.textContent = `auto: ${on ? 'on' : 'off'}`;
			autoBtn.setAttribute('aria-pressed', String(on));
		}
	};
	setAuto(auto);
	autoBtn?.addEventListener('click', () => setAuto(!auto));
	document.querySelectorAll<HTMLButtonElement>('[data-op]').forEach((b) =>
		b.addEventListener('click', () => {
			setAuto(false);
			commit(b.dataset.op as Op);
		}),
	);

	commit();
	setInterval(() => {
		if (auto && !document.hidden) commit();
	}, 1200);
}

function setupRouter(reduced: boolean) {
	const wires = document.getElementById('wires');
	const subsG = document.getElementById('subs');
	const packets = document.getElementById('packets');
	const lsnText = document.getElementById('lsn');
	if (!wires || !subsG || !packets || !lsnText) return null;

	const boxes: { g: SVGGElement; badge: SVGTextElement; path: SVGPathElement; timer?: number }[] = [];
	SUBS.forEach((s, i) => {
		const y = 12 + i * 60;
		const cy = y + 24;
		const path = el('path', { d: `M560 190 C 630 190, 630 ${cy}, 700 ${cy}`, class: 'wire' }) as SVGPathElement;
		wires.appendChild(path);
		const g = el('g', { class: 'sub' }) as SVGGElement;
		g.appendChild(el('rect', { x: 700, y, width: 300, height: 48, rx: 8 }));
		const name = el('text', { x: 716, y: y + 20 });
		name.textContent = `subscription ${i + 1}`;
		const q = el('text', { x: 716, y: y + 38, class: 'q' });
		q.textContent = `WHERE ${s.label}`;
		const badge = el('text', { x: 984, y: y + 21, 'text-anchor': 'end', class: 'badge', opacity: 0 }) as SVGTextElement;
		g.append(name, q, badge);
		subsG.appendChild(g);
		boxes.push({ g, badge, path });
	});

	const animate = (dur: number, step: (t: number) => void, done: () => void) => {
		if (reduced) {
			step(1);
			done();
			return;
		}
		const t0 = performance.now();
		const frame = (now: number) => {
			const t = Math.min(1, (now - t0) / dur);
			step(t);
			if (t < 1) requestAnimationFrame(frame);
			else done();
		};
		requestAnimationFrame(frame);
	};
	const ease = (t: number) => 1 - (1 - t) ** 3;

	const hit = (i: number, kind: Kind) => {
		const b = boxes[i];
		b.g.classList.add('hit');
		b.badge.textContent = `${SIGN[kind]}1`;
		b.badge.setAttribute('fill', COLORS[kind]);
		b.badge.setAttribute('opacity', '1');
		window.clearTimeout(b.timer);
		b.timer = window.setTimeout(() => {
			b.g.classList.remove('hit');
			b.badge.setAttribute('opacity', '0');
		}, 800);
	};

	return {
		send(sql: string, lsn: string, hits: (Kind | null)[], counted: () => void) {
			const w = sql.length * 6.8 + 18;
			const pill = el('g', { class: 'pkt' });
			pill.appendChild(el('rect', { x: 0, y: -11, width: w, height: 22, rx: 6, fill: 'url(#ir)' }));
			const label = el('text', { x: 9, y: 4 });
			label.textContent = sql;
			pill.appendChild(label);
			packets.appendChild(pill);
			const from = -w;
			const to = 440 - w;
			animate(
				1100,
				(t) => {
					pill.setAttribute('transform', `translate(${from + (to - from) * ease(t)} 190)`);
					pill.setAttribute('opacity', String(t > 0.85 ? 1 - (t - 0.85) / 0.15 : 1));
				},
				() => {
					pill.remove();
					lsnText.textContent = lsn;
					counted();
					hits.forEach((kind, i) => {
						if (!kind) return;
						const path = boxes[i].path;
						const len = path.getTotalLength();
						const dot = el('circle', { r: 5, fill: COLORS[kind] });
						packets.appendChild(dot);
						animate(
							550,
							(t) => {
								const p = path.getPointAtLength(len * ease(t));
								dot.setAttribute('cx', String(p.x));
								dot.setAttribute('cy', String(p.y));
							},
							() => {
								dot.remove();
								hit(i, kind);
							},
						);
					});
				},
			);
		},
	};
}
