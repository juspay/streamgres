// The one-core write test, as published in the "One core" tab of
// docs/project/benchmarks.mdx: change both together. Times are in milliseconds.

export type Rate = { writes: number; kept: number; runs: number; half: number; most: number; busy: number };

export const rates: Rate[] = [
	{ writes: 5_000, kept: 1, runs: 1, half: 2.2, most: 7.2, busy: 36 },
	{ writes: 10_000, kept: 1, runs: 1, half: 1.7, most: 7.1, busy: 37 },
	{ writes: 20_000, kept: 4, runs: 4, half: 1.9, most: 8.1, busy: 60 },
	{ writes: 22_500, kept: 3, runs: 3, half: 2.1, most: 13, busy: 68 },
	{ writes: 25_000, kept: 8, runs: 11, half: 2.2, most: 14, busy: 73 },
	{ writes: 27_500, kept: 5, runs: 6, half: 2.2, most: 14, busy: 80 },
	{ writes: 30_000, kept: 1, runs: 6, half: 3.1, most: 146, busy: 88 },
	{ writes: 35_000, kept: 0, runs: 5, half: 4.6, most: 691, busy: 91 },
	{ writes: 40_000, kept: 0, runs: 3, half: 6.2, most: 405, busy: 92 },
];

/** The highest rate that every run kept up with: where the dial starts. */
export const BEST = rates.findIndex((r) => r.writes === 22_500);

/** One frame of a 60 Hz screen, and how many of them the bar has room for. */
export const FRAME = 1000 / 60;
export const FRAMES = 10;

/** Most runs fell behind, so changes were left waiting. */
export const behind = (r: Rate) => r.kept * 2 < r.runs;

export const verdict = (r: Rate) => {
	if (r === rates[BEST]) return 'The most that every run kept up with';
	if (r.runs === 1) return 'The one run kept up';
	if (r.kept === r.runs) return `All ${r.runs} runs kept up`;
	return r.kept ? `${r.kept} of ${r.runs} runs kept up` : `None of ${r.runs} runs kept up`;
};

export const arrival = (r: Rate) => {
	return `Half the changes arrive in ${r.half} ms and 99 of 100 in ${r.most} ms: ${r.most < FRAME ? 'less than one frame on your screen' : `about ${Math.round(r.most / FRAME)} frames`}.`;
};

/** How far along the bar a time is, in percent. */
export const along = (ms: number) => Math.min(100, (ms / (FRAME * FRAMES)) * 100);
