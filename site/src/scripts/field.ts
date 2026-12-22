// The page's one background: a fixed field of pixels, warm at its centre and
// cool at the edges. Each section says where the glow sits and how bright it is
// (`data-glow="x y power"`), and the field drifts there as it scrolls into
// view. It dims behind text, so words stay readable wherever the glow is. The
// pointer lights the pixels around it; `pulse` sends out a ring.

const CELL = 26;
const RING = 1500;
const REACH = 150; // how far the pointer lights
const SOFT = 90; // how far the dimming behind text takes to fade
const TEXT =
	'.hero-line, .cut-text, .route-intro, .fan, .benchmark-heading-copy, .benchmark-comparison, .bench-bottom, .split-text, .sec-head, .choices, .answers h2, .showcase-head-in, .open-deck, .latest';
let rings: number[] = [];

export const pulse = () => void rings.push(performance.now());

export function startField(reduced: boolean) {
	const canvas = document.getElementById('field') as HTMLCanvasElement | null;
	const ctx = canvas?.getContext('2d');
	if (!canvas || !ctx) return;
	const stops = [...document.querySelectorAll<HTMLElement>('[data-glow]')].map((section) => {
		const [x, y, power] = section.dataset.glow!.split(' ').map(Number);
		return { section, x, y, power };
	});
	if (!stops.length) return;
	const texts = [...document.querySelectorAll<HTMLElement>(TEXT)];
	let w = 0;
	let h = 0;
	let now = { x: stops[0].x, y: stops[0].y, power: stops[0].power };
	const pointer = { x: 0, y: 0, light: 0, on: false };

	const seed = (x: number, y: number) => {
		const v = Math.sin(x * 127.1 + y * 311.7) * 43758.5453;
		return v - Math.floor(v);
	};
	// The section across the middle of the screen, else the last one passed.
	const target = () => {
		let found = stops[0];
		for (const stop of stops) if (stop.section.getBoundingClientRect().top <= h * 0.5) found = stop;
		return found;
	};

	const draw = (time: number) => {
		ctx.clearRect(0, 0, w, h);
		rings = rings.filter((start) => time - start < RING);
		const cx = w * now.x;
		const cy = h * now.y;
		const quiet = texts.map((el) => el.getBoundingClientRect()).filter((r) => r.bottom > -SOFT && r.top < h + SOFT);
		for (let y = 0; y * CELL < h; y++) {
			for (let x = 0; x * CELL < w; x++) {
				const px = x * CELL + CELL / 2;
				const py = y * CELL + CELL / 2;
				const dx = (px - cx) / (w * 0.5);
				const dy = (py - cy) / (h * 0.46);
				const s = seed(x, y);
				let light = 0.07 * s + Math.exp(-(dx * dx * 1.5 + dy * dy * 2.2)) * (0.3 + 0.7 * s);
				light *= 0.72 + 0.28 * Math.sin(time / 900 + s * 40);
				if (rings.length) {
					const far = Math.hypot(px - cx, py - cy);
					for (const start of rings) {
						const age = (time - start) / RING;
						const off = (far - age * w * 0.62) / 70;
						light += Math.exp(-off * off) * (1 - age) * 0.75 * (0.35 + 0.65 * s);
					}
				}
				light *= now.power;
				let shade = 0;
				for (const r of quiet) {
					const out = Math.hypot(Math.max(r.left - px, 0, px - r.right), Math.max(r.top - py, 0, py - r.bottom));
					shade = Math.max(shade, 1 - out / SOFT);
				}
				light *= 1 - 0.78 * shade;
				let cool = Math.min(1, Math.abs(dx) * 1.15);
				if (pointer.light > 0.01) {
					const near = Math.max(0, 1 - Math.hypot(px - pointer.x, py - pointer.y) / REACH) * pointer.light;
					light += near * near * 0.5 * (0.4 + 0.6 * s);
					cool *= 1 - near;
				}
				if (light < 0.02) continue;
				const mix = (warm: number, blue: number) => Math.round(warm + (blue - warm) * cool);
				ctx.fillStyle = `rgba(${mix(255, 86)},${mix(122, 124)},${mix(56, 226)},${Math.min(0.85, light * 0.72)})`;
				ctx.fillRect(x * CELL, y * CELL, CELL - 2, CELL - 2);
			}
		}
	};

	const size = () => {
		const dpr = Math.min(devicePixelRatio || 1, 1.5);
		w = innerWidth;
		h = innerHeight;
		canvas.width = Math.round(w * dpr);
		canvas.height = Math.round(h * dpr);
		ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
		now = { ...target() };
		draw(performance.now());
	};
	size();
	addEventListener('resize', size);
	if (reduced) {
		// No drift or shimmer: redraw only when another section takes over.
		let shown = target();
		addEventListener(
			'scroll',
			() => {
				const next = target();
				if (next === shown) return;
				shown = next;
				now = { ...next };
				draw(0);
			},
			{ passive: true },
		);
		return;
	}
	if (matchMedia('(hover: hover)').matches) {
		addEventListener(
			'pointermove',
			(event) => {
				pointer.x = event.clientX;
				pointer.y = event.clientY;
				pointer.on = true;
			},
			{ passive: true },
		);
		document.documentElement.addEventListener('pointerleave', () => (pointer.on = false));
	}
	let drawn = 0;
	const loop = (time: number) => {
		if (time - drawn > 40) {
			drawn = time;
			const to = target();
			now.x += (to.x - now.x) * 0.06;
			now.y += (to.y - now.y) * 0.06;
			now.power += (to.power - now.power) * 0.06;
			pointer.light += ((pointer.on ? 1 : 0) - pointer.light) * 0.15;
			draw(time);
		}
		requestAnimationFrame(loop);
	};
	requestAnimationFrame(loop);
}
