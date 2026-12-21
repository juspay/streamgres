// The routing section: one ticket you can change, and eight subscriptions.
// Clicking a field of the ticket commits an UPDATE; the keys commit an INSERT
// or a DELETE. Each write is routed with the rule Streamgres uses: a
// subscription receives a delta only when the row entered, left or changed
// inside its result. Only those subscriptions light up, and a signal line
// runs from the ticket through the router spine into each of them.

type Row = { id: number; title: string; status: 'open' | 'closed'; team: 1 | 2 | 3; prio: 'low' | 'high' };
type Kind = 'add' | 'del' | 'upd';
type Op = 'insert' | 'update' | 'delete';
type Field = 'status' | 'team' | 'prio';
type Write = { op: Op; field?: Field; before?: Row; after?: Row };

export const TITLES = [
	'login timeout', 'export to CSV', 'dark mode', 'flaky test', 'slow search', 'invoice PDF',
	'webhook retry', 'SSO redirect', 'rate limit', 'mobile layout', 'cache miss', 'audit log',
	'billing email', 'upload fails', 'typo in docs', 'memory leak', 'sort order', 'push token',
];
const SUBS: { sql: string; pred: (r: Row) => boolean }[] = [
	{ sql: "status = 'open' AND team = 3", pred: (r) => r.status === 'open' && r.team === 3 },
	{ sql: "priority = 'high' AND team = 1", pred: (r) => r.prio === 'high' && r.team === 1 },
	{ sql: "status = 'closed' AND team = 2", pred: (r) => r.status === 'closed' && r.team === 2 },
	{ sql: "status = 'open' AND priority = 'high'", pred: (r) => r.status === 'open' && r.prio === 'high' },
	{ sql: "team = 2 AND priority = 'low' AND status = 'open'", pred: (r) => r.team === 2 && r.prio === 'low' && r.status === 'open' },
	{ sql: "priority = 'high' AND status = 'closed'", pred: (r) => r.prio === 'high' && r.status === 'closed' },
	{ sql: "team = 1 AND status = 'open'", pred: (r) => r.team === 1 && r.status === 'open' },
	{ sql: "team = 3 AND priority = 'low'", pred: (r) => r.team === 3 && r.prio === 'low' },
];
const BADGE: Record<Kind, string> = { add: '+1', del: '−1', upd: '~1' };
const COLOR: Record<Kind, string> = { add: 'var(--add)', del: 'var(--del)', upd: 'var(--upd)' };

const rand = <T>(xs: readonly T[]): T => xs[Math.floor(Math.random() * xs.length)];
const hex = (n: number) => n.toString(16).toUpperCase();
const sqlHtml = (sql: string) =>
	`<span class="kw">WHERE</span> ` +
	sql
		.replace(/&/g, '&amp;')
		.replace(/\b(AND|OR)\b/g, '<span class="kw">$1</span>')
		.replace(/'([^']*)'/g, `<span class="str">'$1'</span>`);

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
	for (let i = 0; i < 48; i++) {
		const r = newRow();
		table.set(r.id, r);
	}
	let current: Row = rand([...table.values()]);

	const change = (row: Row, field: Field): Row => {
		const after = { ...row };
		if (field === 'status') after.status = row.status === 'open' ? 'closed' : 'open';
		if (field === 'prio') after.prio = row.prio === 'high' ? 'low' : 'high';
		if (field === 'team') after.team = row.team === 3 ? 1 : ((row.team + 1) as 2 | 3);
		return after;
	};

	const route = (w: Write, pred: (r: Row) => boolean): Kind | null => {
		const was = !!w.before && pred(w.before);
		const is = !!w.after && pred(w.after);
		if (was && is) return 'upd';
		if (is) return 'add';
		if (was) return 'del';
		return null;
	};
	const count = (pred: (r: Row) => boolean) => {
		let n = 0;
		for (const r of table.values()) if (pred(r)) n += 1;
		return n;
	};

	const view = setupView(reduced, SUBS.map((s) => count(s.pred)));
	let writes = 0;
	let deltas = 0;
	let untouched = 0;
	const stWrites = document.getElementById('st-writes');
	const stDeltas = document.getElementById('st-deltas');
	const stSkip = document.getElementById('st-skip');
	const hero = document.getElementById('hero-live');
	const heroLsn = document.getElementById('hero-lsn');
	const heroRule = hero?.querySelector<HTMLElement>('.hero-live-rule');
	const heroDelta = document.getElementById('hero-delta');
	const heroOp = document.getElementById('hero-op');
	const heroRow = document.getElementById('hero-row');
	const heroState = document.getElementById('hero-state');
	let heroTimer = 0;

	const updateHero = (w: Write, kind: Kind | null, position: string) => {
		if (!hero || !heroDelta || !heroOp || !heroRow || !heroState || !heroLsn) return;
		const id = w.after?.id ?? w.before?.id;
		heroLsn.textContent = `WAL · COMMIT ${position}`;
		if (heroRule) heroRule.dataset.kind = kind ?? 'none';
		heroDelta.dataset.kind = kind ?? 'none';
		heroRow.textContent = `#${id ?? '—'} · tickets`;
		heroOp.textContent = kind === 'add' ? 'ADD' : kind === 'del' ? 'REMOVE' : kind === 'upd' ? 'UPDATE' : 'NO DELTA';
		heroState.textContent = kind === 'add' ? 'entered result' : kind === 'del' ? 'left result' : kind === 'upd' ? 'row changed' : 'query unchanged';
		heroDelta.classList.remove('arrive');
		hero.classList.remove('just-committed');
		window.clearTimeout(heroTimer);
		if (!reduced) requestAnimationFrame(() => {
			heroDelta.classList.add('arrive');
			hero.classList.add('just-committed');
			heroTimer = window.setTimeout(() => hero?.classList.remove('just-committed'), 520);
		});
	};

	const apply = (w: Write) => {
		if (w.after) table.set(w.after.id, w.after);
		else if (w.before) table.delete(w.before.id);
		lsn += 0x40 + Math.floor(Math.random() * 0x400);
		const position = `0/${hex(lsn)}`;
		const hits = SUBS.map((s) => route(w, s.pred));
		const counts = SUBS.map((s) => count(s.pred));
		const touched = hits.filter(Boolean).length;
		writes += 1;
		deltas += touched;
		untouched += SUBS.length - touched;
		if (stWrites) stWrites.textContent = writes.toLocaleString();
		if (stDeltas) stDeltas.textContent = deltas.toLocaleString();
		if (stSkip) stSkip.textContent = `${(untouched / writes).toFixed(1)} of ${SUBS.length}`;
		view?.commit(w, position, hits, counts);
		updateHero(w, hits[0], position);
	};

	const update = (field: Field) => {
		const after = change(current, field);
		const w: Write = { op: 'update', field, before: current, after };
		current = after;
		apply(w);
	};
	const insert = () => {
		const r = newRow();
		current = r;
		apply({ op: 'insert', after: r });
	};
	const remove = () => {
		const gone = current;
		apply({ op: 'delete', before: gone });
		current = rand([...table.values()]);
		window.setTimeout(() => view?.show(current), 1800);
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
			const op = b.dataset.op as Op;
			if (op === 'insert') insert();
			else if (op === 'delete') remove();
			else update(rand(['status', 'prio', 'team'] as const));
		}),
	);
	document.querySelectorAll<HTMLButtonElement>('.ticket .field').forEach((b) =>
		b.addEventListener('click', () => {
			setAuto(false);
			update(b.dataset.field as Field);
		}),
	);

	view?.show(current);
	let step = 0;
	setInterval(() => {
		if (!auto || document.hidden) return;
		step += 1;
		if (step % 7 === 0) insert();
		else {
			if (step % 3 === 0) current = rand([...table.values()]);
			update(rand(['status', 'status', 'prio', 'team'] as const));
		}
	}, 2400);
}

function fieldHtml(f: Field, r: Row) {
	if (f === 'status') return `<span class="pill is-${r.status}">${r.status}</span>`;
	if (f === 'team') return `<span class="chip">team ${r.team}</span>`;
	return `<span class="chip prio-${r.prio}">${r.prio}</span>`;
}

function setupView(reduced: boolean, initial: number[]) {
	const list = document.getElementById('subs-list');
	const fan = document.getElementById('fan');
	const svg = document.getElementById('fan-lines') as SVGSVGElement | null;
	const ticket = document.getElementById('ticket');
	const score = document.getElementById('fan-score');
	const spineLsn = document.getElementById('spine-lsn');
	const tOp = document.getElementById('t-op');
	const tLsn = document.getElementById('t-lsn');
	const tId = document.getElementById('t-id');
	const tTitle = document.getElementById('t-title');
	if (!list || !fan || !svg || !ticket || !score || !spineLsn || !tOp || !tLsn || !tId || !tTitle) return null;

	const rows = SUBS.map((s, i) => {
		const li = document.createElement('li');
		li.className = 'sub-row';
		li.innerHTML =
			`<span class="sub-sql mono">${sqlHtml(s.sql)}</span>` +
			`<span class="sub-badge mono"></span>` +
			`<b class="sub-count mono">${initial[i]}</b>`;
		list.appendChild(li);
		return { li, badge: li.querySelector<HTMLElement>('.sub-badge')!, count: li.querySelector<HTMLElement>('.sub-count')! };
	});

	const show = (r: Row) => {
		tId.textContent = `#${r.id}`;
		tTitle.textContent = r.title;
		(['status', 'prio', 'team'] as Field[]).forEach((f) => {
			const el = document.getElementById(`t-${f}`)!;
			el.innerHTML = fieldHtml(f, r);
			el.parentElement!.classList.remove('changed');
		});
		ticket.dataset.op = '';
	};

	// Signal lines: ticket → spine → each subscription the write reached.
	const SVGNS = 'http://www.w3.org/2000/svg';
	const draw = (hits: (number | null)[], kinds: (Kind | null)[]) => {
		svg.innerHTML = '';
		const box = fan.getBoundingClientRect();
		svg.setAttribute('viewBox', `0 0 ${box.width} ${box.height}`);
		const t = ticket.getBoundingClientRect();
		const spine = fan.querySelector('.fan-spine')!.getBoundingClientRect();
		const sx = spine.left + spine.width / 2 - box.left;
		const oy = t.top + t.height / 2 - box.top;
		const ox = t.right - box.left;
		const node = fan.querySelector<HTMLElement>('.spine-node');
		if (node) node.style.top = `${oy - (spine.top - box.top)}px`;
		const listBox = list.getBoundingClientRect();
		const rail = document.createElementNS(SVGNS, 'path');
		rail.setAttribute('d', `M${sx} ${listBox.top - box.top + 8} V${listBox.bottom - box.top - 8}`);
		rail.setAttribute('class', 'rail');
		svg.appendChild(rail);
		rows.forEach((r, i) => {
			const rb = r.li.getBoundingClientRect();
			const y = rb.top + rb.height / 2 - box.top;
			const stub = document.createElementNS(SVGNS, 'path');
			stub.setAttribute('d', `M${sx} ${y} H${rb.left - box.left}`);
			stub.setAttribute('class', 'stub');
			svg.appendChild(stub);
			const kind = kinds[i];
			if (hits[i] === null || !kind) return;
			const line = document.createElementNS(SVGNS, 'path');
			line.setAttribute('d', `M${ox} ${oy} H${sx} V${y} H${rb.left - box.left}`);
			line.setAttribute('class', `signal ${kind}`);
			line.style.stroke = COLOR[kind];
			svg.appendChild(line);
			if (!reduced) {
				const len = line.getTotalLength();
				line.style.strokeDasharray = `${len}`;
				line.style.strokeDashoffset = `${len}`;
				line.getBoundingClientRect();
				line.style.transition = 'stroke-dashoffset 0.45s cubic-bezier(0.2,0.7,0.2,1), opacity 0.8s ease 1.4s';
				line.style.strokeDashoffset = '0';
				line.style.opacity = '0.25';
			}
		});
	};
	window.addEventListener('resize', () => draw([], []));
	requestAnimationFrame(() => draw([], []));

	return {
		show,
		commit(w: Write, position: string, kinds: (Kind | null)[], counts: number[]) {
			const row = (w.after ?? w.before)!;
			tOp.textContent = w.op.toUpperCase();
			tOp.dataset.op = w.op;
			tLsn.textContent = position;
			spineLsn.textContent = position;
			tId.textContent = `#${row.id}`;
			tTitle.textContent = row.title;
			(['status', 'prio', 'team'] as Field[]).forEach((f) => {
				const el = document.getElementById(`t-${f}`)!;
				const changed = w.op === 'update' && w.field === f;
				el.parentElement!.classList.toggle('changed', changed);
				el.innerHTML = changed
					? `<span class="was">${fieldHtml(f, w.before!)}</span><span class="arrow">→</span>${fieldHtml(f, w.after!)}`
					: fieldHtml(f, row);
			});
			ticket.dataset.op = w.op;

			const reached = kinds.filter(Boolean).length;
			score.innerHTML = `reached <b>${reached}</b> of ${SUBS.length} subscriptions · <span>${SUBS.length - reached} untouched</span>`;
			rows.forEach((r, i) => {
				r.li.classList.remove('hit', 'add', 'del', 'upd');
				r.badge.textContent = '';
				r.count.textContent = String(counts[i]);
			});
			fan.classList.toggle('has-hits', reached > 0);
			draw(kinds.map((k, i) => (k ? i : null)), kinds);
			window.setTimeout(
				() => {
					rows.forEach((r, i) => {
						const kind = kinds[i];
						if (!kind) return;
						r.li.classList.add('hit', kind);
						r.badge.textContent = BADGE[kind];
					});
				},
				reduced ? 0 : 380,
			);
		},
	};
}
