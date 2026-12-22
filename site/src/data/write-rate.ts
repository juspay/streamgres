// Write-rate test, December 2026, Streamgres 140f5a7 on 2 cores of an Apple
// M1 Pro. Each write edits one 1 KB row in its own transaction, watched by 2
// of 200 clients. Milliseconds from PostgreSQL's commit until a client has
// applied the change, over 120 seconds; medians of the runs at each rate.
// The full tables are in docs/project/benchmarks.mdx.
export const writeRate = [
	{ writes: 1000, p50: 0.321, p99: 0.968 },
	{ writes: 2000, p50: 0.248, p99: 0.882 },
	{ writes: 4000, p50: 0.281, p99: 0.685 },
	{ writes: 8000, p50: 0.323, p99: 2.337 },
	{ writes: 16000, p50: 0.398, p99: 2.769 },
	{ writes: 20000, p50: 0.474, p99: 3.347 },
	{ writes: 24000, p50: 0.521, p99: 3.348 },
	{ writes: 28000, p50: 0.754, p99: 6.861 },
];
