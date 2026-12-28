// The one-core dial (src/components/CoreDial.astro). Turning it changes the
// numbers, all measured, and the stream, which is a drawing: squares leave
// PostgreSQL at the chosen rate, and past the limit they wait in front of the core.

import { along, arrival, behind, rates, verdict, type Rate } from '../data/core';

const LANES = 11;
const SPEED = 170; // pixels a second
const SQUARES = 1 / 720; // squares a second for each write a second
const THROUGH = 16_000 * SQUARES; // what passes once most runs fell behind
const MOVING = '#ff6a13';
const WAITING = '#efeee9';

type Square = { x: number; waits: boolean };

export function startCore() {
	const root = document.getElementById('core');
	const stream = document.getElementById('core-stream');
	const canvas = stream?.querySelector('canvas');
	const ctx = canvas?.getContext('2d');
	const dial = document.getElementById('core-dial');
	const input = dial?.querySelector('input');
	const pause = document.getElementById('core-pause');
	if (!root || !stream || !canvas || !ctx || !dial || !input || !pause) return;
	const set = (id: string, text: string) => (document.getElementById(id)!.textContent = text);
	const still = matchMedia('(prefers-reduced-motion: reduce)');

	let rate: Rate = rates[Number(input.value)];
	let queues: Square[][] = [];
	let sent: { x: number; row: number }[] = [];
	let due = 0; // squares to put on the stream
	let room = 0; // squares the core may let through
	let turn = 0;
	let out = 0;
	let size = { w: 0, h: 0, from: 0, core: 0, out: 0, end: 0, step: 0 };

	const measure = () => {
		const box = stream.getBoundingClientRect();
		const [db, core, screen] = [...stream.querySelectorAll('.stop')].map((el) => el.getBoundingClientRect());
		const scale = Math.min(2, devicePixelRatio || 1);
		size = { w: box.width, h: box.height, from: db.right - box.left, core: core.left - box.left, out: core.right - box.left, end: screen.left - box.left, step: box.height / LANES };
		canvas.width = Math.round(size.w * scale);
		canvas.height = Math.round(size.h * scale);
		ctx.setTransform(scale, 0, 0, scale, 0, 0);
	};

	const step = (dt: number) => {
		const pitch = size.step;
		due += rate.writes * SQUARES * dt;
		for (; due >= 1; due--) {
			// The next lane in a scattered order, so the squares form no pattern.
			const lane = queues[(turn = (turn + 4) % LANES)];
			const tail = lane.at(-1);
			const x = size.from - pitch * (1 + Math.random() * 3);
			if (!tail || tail.x - x > pitch) lane.push({ x, waits: false });
		}
		const limited = behind(rate);
		room = limited ? Math.min(3, room + THROUGH * dt) : Infinity;
		const first = Math.floor(Math.random() * LANES);
		for (let k = 0; k < LANES; k++) {
			const lane = queues[(first + k) % LANES];
			let ahead = size.core;
			for (let i = 0; i < lane.length; i++) {
				const square = lane[i];
				const next = square.x + SPEED * dt;
				if (i === 0 && next >= ahead - pitch && room >= 1) {
					lane.shift();
					room--;
					i--;
					// One write, two clients: a square for each screen.
					const row = (out = (out + 2) % 5);
					sent.push({ x: size.out - pitch, row }, { x: size.out - pitch, row: row + 6 });
					continue;
				}
				square.waits = next > ahead - pitch;
				square.x = Math.max(square.x, Math.min(next, ahead - pitch));
				ahead = square.x;
			}
		}
		for (const s of sent) s.x += SPEED * 2 * dt;
		sent = sent.filter((s) => s.x < size.end);
	};

	const paint = () => {
		const pitch = size.step;
		const side = Math.round(pitch * 0.62);
		const top = (pitch - side) / 2;
		ctx.clearRect(0, 0, size.w, size.h);
		for (const colour of [MOVING, WAITING]) {
			ctx.fillStyle = colour;
			queues.forEach((lane, row) => {
				for (const s of lane) if (s.waits === (colour === WAITING)) ctx.fillRect(s.x, row * pitch + top, side, side);
			});
		}
		ctx.fillStyle = MOVING;
		for (const s of sent) ctx.fillRect(s.x, s.row * pitch + top, side, side);
	};

	/** The stream as it looks after a few seconds at this rate. */
	const settle = () => {
		queues = Array.from({ length: LANES }, () => []);
		sent = [];
		for (let i = 0; i < 300; i++) step(1 / 50);
		paint();
	};

	let seen = false;
	let paused = false;
	let running = false;
	let before = 0;
	const frame = (now: number) => {
		if (!seen || paused || still.matches) return void (running = false);
		step(Math.min(0.05, (now - before) / 1000));
		before = now;
		paint();
		requestAnimationFrame(frame);
	};
	const go = () => {
		if (running || !seen || paused || still.matches) return;
		running = true;
		before = performance.now();
		requestAnimationFrame(frame);
	};

	let width = 0;
	new ResizeObserver(() => {
		if (stream.clientWidth === width) return;
		width = stream.clientWidth;
		measure();
		settle();
	}).observe(stream);
	new IntersectionObserver(([entry]) => {
		seen = entry.isIntersecting;
		go();
	}).observe(stream);

	input.addEventListener('input', () => {
		rate = rates[Number(input.value)];
		const writes = rate.writes.toLocaleString('en');
		input.setAttribute('aria-valuetext', writes);
		dial.style.setProperty('--at', String(Number(input.value) / (rates.length - 1)));
		set('core-writes', writes);
		set('core-verdict', verdict(rate));
		set('core-busy', `${rate.busy}%`);
		set('core-arrival', arrival(rate));
		const frames = document.getElementById('core-frames')!;
		frames.style.setProperty('--half', `${along(rate.half)}%`);
		frames.style.setProperty('--most', `${along(rate.most)}%`);
		if (still.matches || paused) settle();
	});
	pause.addEventListener('click', () => {
		paused = !paused;
		pause.textContent = paused ? 'Play' : 'Pause';
		go();
	});
	dial.hidden = false;
	pause.hidden = still.matches;
}
