// The page background: a river of packets flowing through lanes, like
// write-ahead log traffic. The cursor is a subscriber: an orb that follows
// it pulls nearby packets out of the stream and counts the deltas it
// receives. Scrolling pushes the stream faster, and a spine down the side
// fills with the page, showing a log position that advances as you read.

type P = {
	x: number;
	y: number;
	px: number;
	py: number;
	vx: number;
	vy: number;
	lane: number;
	phase: number;
	speed: number;
	size: number;
	color: string;
	caught: boolean;
	hot: string;
};

const COLORS = ['62,230,193', '62,230,193', '62,230,193', '111,184,255'];
const CAUGHT = ['62,230,193', '111,184,255', '255,198,92', '255,107,129'];

export function startField() {
	const canvas = document.getElementById('field') as HTMLCanvasElement | null;
	const ctx = canvas?.getContext('2d');
	if (!canvas || !ctx) return;
	const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
	const fine = window.matchMedia('(pointer: fine)').matches;

	let w = 0;
	let h = 0;
	let dpr = 1;
	let lanes: number[] = [];
	let colHalf = 580;
	const ps: P[] = [];

	const spawn = (p: P, anywhere: boolean) => {
		p.lane = Math.floor(Math.random() * lanes.length);
		p.x = anywhere ? Math.random() * w : -20 - Math.random() * w * 0.3;
		p.y = lanes[p.lane] + (Math.random() - 0.5) * 40;
		p.px = p.x;
		p.py = p.y;
		p.vx = 0;
		p.vy = 0;
		p.phase = Math.random() * Math.PI * 2;
		p.speed = 0.6 + Math.random() * 1.6;
		p.size = Math.random() < 0.08 ? 2.2 : 1 + Math.random() * 0.8;
		p.color = COLORS[Math.floor(Math.random() * COLORS.length)];
		p.hot = CAUGHT[Math.floor(Math.random() * CAUGHT.length)];
		p.caught = false;
	};

	const resize = () => {
		dpr = Math.min(window.devicePixelRatio || 1, 2);
		colHalf = Math.min(580, window.innerWidth / 2 - 24);
		w = window.innerWidth;
		h = window.innerHeight;
		canvas.width = w * dpr;
		canvas.height = h * dpr;
		ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
		const n = Math.max(5, Math.round(h / 110));
		lanes = Array.from({ length: n }, (_, i) => ((i + 0.5) / n) * h);
		const target = Math.round(Math.min(320, (w * h) / 5200) * (reduced ? 0.5 : 1));
		while (ps.length < target) {
			const p = {} as P;
			spawn(p, true);
			ps.push(p);
		}
		ps.length = target;
		ctx.fillStyle = '#06080d';
		ctx.fillRect(0, 0, w, h);
	};
	resize();
	window.addEventListener('resize', resize);

	// The subscriber orb.
	const orb = document.getElementById('orb');
	const orbCount = document.getElementById('orb-count');
	let mx = w * 0.72;
	let my = h * 0.35;
	let ox = mx;
	let oy = my;
	let active = false;
	let caught = 0;
	if (fine && orb) {
		window.addEventListener('pointermove', (e) => {
			mx = e.clientX;
			my = e.clientY;
			if (!active) {
				active = true;
				orb.classList.add('on');
			}
		});
		document.addEventListener('pointerleave', () => {
			active = false;
			orb.classList.remove('on');
		});
	}

	// Scroll: the stream speeds up with scroll velocity; lanes drift with the page.
	let lastY = window.scrollY;
	let boost = 0;
	let drift = 0;
	window.addEventListener(
		'scroll',
		() => {
			const y = window.scrollY;
			const d = y - lastY;
			lastY = y;
			boost = Math.min(10, boost + Math.abs(d) * 0.05);
			drift += d * 0.25;
		},
		{ passive: true },
	);

	let t = 0;
	let pulse = 0;
	const R = 190;
	const frame = () => {
		if (!document.hidden) {
			t += 1;
			boost *= 0.94;
			const mult = 1 + boost;
			ctx.globalCompositeOperation = 'source-over';
			ctx.fillStyle = 'rgba(6,8,13,0.16)';
			ctx.fillRect(0, 0, w, h);
			ctx.globalCompositeOperation = 'lighter';
			ctx.lineCap = 'round';

			const ax = active ? mx : -9999;
			const ay = active ? my : -9999;
			for (const p of ps) {
				p.px = p.x;
				p.py = p.y;
				let laneY = lanes[p.lane] - (drift % h);
				if (laneY < -60) laneY += h + 120;
				if (laneY > h + 60) laneY -= h + 120;
				const wave = Math.sin(p.x * 0.004 + t * 0.012 + p.phase) * 26 + Math.sin(p.x * 0.0013 + p.lane) * 40;
				const ty = laneY + wave;
				p.vx += (p.speed * mult - p.vx) * 0.08;
				p.vy += (ty - p.y) * 0.015;
				p.vy *= 0.86;

				const dx = ax - p.x;
				const dy = ay - p.y;
				const d = Math.hypot(dx, dy);
				if (d < R) {
					const f = (1 - d / R) ** 2;
					p.vx += (dx / d) * f * 2.4;
					p.vy += (dy / d) * f * 2.4;
					p.caught = true;
					if (d < 16) {
						caught += 1;
						pulse = 1;
						spawn(p, false);
						continue;
					}
				} else if (p.caught) {
					p.caught = false;
				}

				p.x += p.vx;
				p.y += p.vy;
				if (p.x > w + 30 || p.y < -200 || p.y > h + 200) spawn(p, false);

				// Quiet behind the content column, livelier in the margins.
				const off = Math.abs(p.x - w / 2) - colHalf;
				const side = Math.max(0, Math.min(1, (off + 120) / 260));
				const alpha = p.caught ? 0.9 : 0.06 + 0.32 * side;
				ctx.strokeStyle = `rgba(${p.caught ? p.hot : p.color},${alpha})`;
				ctx.lineWidth = p.size;
				ctx.beginPath();
				ctx.moveTo(p.px - p.vx * 5, p.py - p.vy * 5);
				ctx.lineTo(p.x, p.y);
				ctx.stroke();
			}

			if (orb && active) {
				ox += (mx - ox) * 0.18;
				oy += (my - oy) * 0.18;
				pulse *= 0.9;
				orb.style.transform = `translate(${ox}px, ${oy}px) scale(${1 + pulse * 0.25})`;
				if (orbCount) orbCount.textContent = caught.toLocaleString();
			}
		}
		if (!reduced) requestAnimationFrame(frame);
	};
	if (reduced) {
		for (let i = 0; i < 120; i++) frame();
	} else {
		requestAnimationFrame(frame);
	}
}

export function startSpine() {
	const fill = document.getElementById('spine-fill');
	const lsn = document.getElementById('spine-lsn');
	const marks = [...document.querySelectorAll<HTMLElement>('[data-station]')];
	const spine = document.getElementById('spine');
	if (!fill || !lsn || !spine) return;

	spine.querySelector('.stations')!.innerHTML = marks
		.map((m) => `<li data-for="${m.id}"><span></span>${m.dataset.station}</li>`)
		.join('');
	const items = [...spine.querySelectorAll<HTMLElement>('.stations li')];

	const update = () => {
		const max = document.documentElement.scrollHeight - window.innerHeight;
		const f = max > 0 ? Math.min(1, window.scrollY / max) : 0;
		fill.style.transform = `scaleY(${f})`;
		const pos = 0x16b3a20 + Math.round(window.scrollY * 53);
		lsn.textContent = `0/${pos.toString(16).toUpperCase()}`;
		lsn.style.top = `${f * 100}%`;
		const mid = window.innerHeight * 0.45;
		let current = 0;
		marks.forEach((m, i) => {
			if (m.getBoundingClientRect().top < mid) current = i;
		});
		items.forEach((li, i) => li.classList.toggle('on', i <= current));
	};
	update();
	window.addEventListener('scroll', update, { passive: true });
	window.addEventListener('resize', update);
	items.forEach((li) =>
		li.addEventListener('click', () => document.getElementById(li.dataset.for!)?.scrollIntoView({ behavior: 'smooth' })),
	);
}

export function startReveal() {
	const els = document.querySelectorAll('.reveal');
	if (!('IntersectionObserver' in window)) {
		els.forEach((e) => e.classList.add('in'));
		return;
	}
	const io = new IntersectionObserver(
		(entries) => {
			for (const e of entries) {
				if (e.isIntersecting) {
					e.target.classList.add('in');
					io.unobserve(e.target);
				}
			}
		},
		{ threshold: 0.12 },
	);
	els.forEach((e) => io.observe(e));
}
