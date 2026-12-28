// What kind of app a demo is, with the icon shown beside its name.
import type { Icon } from './icons';

export const kinds = {
	game: 'game',
	market: 'market',
	chat: 'chat',
	shop: 'orders',
	dashboard: 'counts',
	agents: 'agents',
	app: 'monitor',
} as const satisfies Record<string, Icon>;

export const kindNames = Object.keys(kinds) as [keyof typeof kinds, ...(keyof typeof kinds)[]];
