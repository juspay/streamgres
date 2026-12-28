// One write against four live queries, for <Matching /> on the How it works page
// and the page's Markdown twin.

export const queries = ['Open tickets of team 3', 'Closed tickets', 'All tickets of team 3', 'Open tickets of team 5'];

/** What each query's screen receives, in the order of `queries`. */
export const writes = [
	{ name: 'Close a ticket of team 3', gets: ['Removed', 'Added', 'Updated', 'Nothing'] },
	{ name: 'Open one for team 5', gets: ['Nothing', 'Nothing', 'Nothing', 'Added'] },
	{ name: 'Move an open one from team 3 to 5', gets: ['Removed', 'Nothing', 'Removed', 'Added'] },
];
