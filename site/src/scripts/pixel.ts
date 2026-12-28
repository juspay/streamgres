/** Puts an icon together from its squares, in a random order. */
export function build(path: SVGPathElement, time = 450) {
	if (matchMedia('(prefers-reduced-motion: reduce)').matches) return;
	const whole = (path.dataset.whole ??= path.getAttribute('d')!);
	const squares = whole.match(/M[^M]+/g)!;
	for (let i = squares.length - 1; i > 0; i--) {
		const j = Math.floor(Math.random() * (i + 1));
		[squares[i], squares[j]] = [squares[j], squares[i]];
	}
	const run = (path.dataset.run = String(Math.random()));
	const start = performance.now();
	const step = (now: number) => {
		if (path.dataset.run !== run) return;
		const done = Math.max(0, (now - start) / time);
		path.setAttribute('d', done < 1 ? squares.slice(0, Math.ceil(done * squares.length)).join('') : whole);
		if (done < 1) requestAnimationFrame(step);
	};
	requestAnimationFrame(step);
}
