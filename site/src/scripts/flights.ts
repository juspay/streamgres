// The flights on the homepage's board and phone. Used at build time to draw
// them and in the browser to change them.

export type Flight = { id: number; departs: string; to: string; gate: string; status: string };
export type Change = Partial<Pick<Flight, 'gate' | 'status'>>;

export const seedFlights = (): Flight[] => [
	{ id: 211, departs: '18:40', to: 'Lisbon', gate: 'A4', status: 'on time' },
	{ id: 214, departs: '18:45', to: 'Oslo', gate: 'B7', status: 'on time' },
	{ id: 219, departs: '18:55', to: 'Nairobi', gate: 'C2', status: 'on time' },
	{ id: 223, departs: '19:05', to: 'San Francisco', gate: 'A9', status: 'delayed' },
	{ id: 226, departs: '19:10', to: 'Osaka', gate: 'B7', status: 'on time' },
	{ id: 230, departs: '19:20', to: 'Bogota', gate: 'B3', status: 'on time' },
];

// What happens to each flight, in turn, ending where it began.
const CHANGES: Change[][] = [
	[{ status: 'boarding' }, { gate: 'A6' }, { status: 'on time' }, { gate: 'A4' }],
	[{ gate: 'C5' }, { status: 'delayed' }, { status: 'on time' }, { gate: 'B7' }],
	[{ status: 'delayed' }, { status: 'on time' }],
	[{ status: 'boarding' }, { status: 'delayed' }],
	[{ gate: 'C5' }, { gate: 'B7' }],
	[{ status: 'delayed' }, { gate: 'C2' }, { status: 'on time' }, { gate: 'B3' }],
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

/** The flight on the phone, as its row on the board. */
export const MINE = 1;

/** The board's columns, one string each from `row`. Phones leave out the time. */
export const COLS = [{ n: 6, wide: true }, { n: 4 }, { n: 14 }, { n: 4 }, { n: 8 }];
export const row = (f: Flight) => [f.departs, String(f.id), f.to, f.gate, f.status];
export const sentence = (text: string) => text.charAt(0).toUpperCase() + text.slice(1);
