// One-core write test, December 2026, Streamgres 140f5a7 on one pinned core.
// Each write edits one 1 KB row in its own transaction, watched by 2 of 200
// clients. p99 is the time from PostgreSQL confirming the commit until the
// client has applied the change, in milliseconds: the median of the valid runs
// at each rate. From benchmark/measured/points.json, commit a2714ab.
// The full tables are in docs/project/benchmarks.mdx.
export const writeRate = [
	{ writes: 5000, p99: 7.153, kept: 1, runs: 1 },
	{ writes: 10000, p99: 7.14, kept: 1, runs: 1 },
	{ writes: 20000, p99: 8.064, kept: 4, runs: 4 },
	{ writes: 22500, p99: 13.308, kept: 3, runs: 3 },
	{ writes: 25000, p99: 14.165, kept: 8, runs: 11 },
	{ writes: 27500, p99: 13.537, kept: 5, runs: 6 },
	{ writes: 30000, p99: 145.528, kept: 1, runs: 6 },
];
