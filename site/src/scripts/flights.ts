// The flights every board on the homepage shows, and how each board lays one
// out. Used at build time to draw the boards and in the browser to change them.

export type Flight = { id: number; departs: string; to: string; gate: string; status: string };
export type Change = Partial<Pick<Flight, 'gate' | 'status'>>;

export const seedFlights = (): Flight[] => [
	{ id: 211, departs: '18:40', to: 'Lisbon', gate: 'A4', status: 'on time' },
	{ id: 214, departs: '18:45', to: 'Oslo', gate: 'B7', status: 'on time' },
	{ id: 219, departs: '18:55', to: 'Nairobi', gate: 'C2', status: 'on time' },
	{ id: 223, departs: '19:05', to: 'San Francisco', gate: 'A9', status: 'delayed' },
	{ id: 226, departs: '19:10', to: 'Osaka', gate: 'B7', status: 'on time' },
	{ id: 230, departs: '19:20', to: 'Bogota', gate: 'B3', status: 'on time' },
	{ id: 237, departs: '19:35', to: 'Jaipur', gate: 'C5', status: 'on time' },
];

// What happens to each flight, in turn, ending where it began. At most three
// flights are ever at gate B7, the number of rows its screen has.
const CHANGES: Change[][] = [
	[{ gate: 'B7' }, { status: 'boarding' }, { gate: 'A4' }, { status: 'on time' }],
	[{ gate: 'B3' }, { status: 'boarding' }, { gate: 'B7' }, { status: 'on time' }],
	[{ status: 'delayed' }, { status: 'on time' }],
	[{ status: 'boarding' }, { status: 'delayed' }],
	[{ gate: 'C5' }, { gate: 'B7' }],
	[{ status: 'delayed' }, { gate: 'C2' }, { status: 'on time' }, { gate: 'B3' }],
	[{ status: 'boarding' }, { status: 'on time' }],
];

/** Hands out each flight's next change. */
export function timetable() {
	const at = CHANGES.map(() => 0);
	return {
		peek: (i: number) => CHANGES[i][at[i]],
		take: (i: number) => {
			const change = CHANGES[i][at[i]];
			at[i] = (at[i] + 1) % CHANGES[i].length;
			return change;
		},
	};
}

/** The flight on the phone in the hero, and the gate with a screen. */
export const MINE = 214;
export const GATE = 'B7';
const GATE_ROWS = 3;

// One string per column, in the order the board declares its columns.
export const fullRow = (f: Flight) => [f.departs, String(f.id), f.to, f.gate, f.status];
export const phoneRows = (flights: Flight[]) => {
	const f = flights.find((x) => x.id === MINE)!;
	return [[f.to, f.departs], ['Gate', f.gate], ['Status', f.status]];
};
export const gateRows = (flights: Flight[]) => {
	const here = flights.filter((f) => f.gate === GATE).map((f) => [f.to, f.status]);
	return Array.from({ length: GATE_ROWS }, (_, i) => here[i] ?? ['', '']);
};
