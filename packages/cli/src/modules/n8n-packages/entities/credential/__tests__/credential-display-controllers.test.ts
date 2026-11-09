import type { INodeProperties } from 'n8n-workflow';

import { findDisplayControllers, isPlainControllerValue } from '../credential-display-controllers';

// Mirrors the Postgres credential: a toggle controls `ssl`, and `ssl` controls three secrets.
const postgresLike: INodeProperties[] = [
	{ displayName: 'Host', name: 'host', type: 'string', default: '' },
	{
		displayName: 'Allow Unauthorized Certs',
		name: 'allowUnauthorizedCerts',
		type: 'boolean',
		default: false,
	},
	{
		displayName: 'SSL',
		name: 'ssl',
		type: 'options',
		options: [
			{ name: 'Disable', value: 'disable' },
			{ name: 'Require', value: 'require' },
		],
		displayOptions: { show: { allowUnauthorizedCerts: [false] } },
		default: 'disable',
	},
	{
		displayName: 'CA Certificate',
		name: 'caCertificate',
		type: 'string',
		typeOptions: { password: true },
		displayOptions: { show: { ssl: ['allow', 'require'] } },
		default: '',
	},
];

describe('findDisplayControllers', () => {
	it('returns the controller of a field that carries an exported expression', () => {
		const controllers = findDisplayControllers(
			[
				{ displayName: 'Auth', name: 'authentication', type: 'boolean', default: false },
				{
					displayName: 'User',
					name: 'username',
					type: 'string',
					displayOptions: { show: { authentication: [true] } },
					default: '',
				},
			],
			['username'],
		);

		expect(controllers).toEqual(new Set(['authentication']));
	});

	it('walks up the chain: the controller of a controller travels too', () => {
		const controllers = findDisplayControllers(postgresLike, ['caCertificate']);

		expect(controllers).toEqual(new Set(['ssl', 'allowUnauthorizedCerts']));
	});

	it('also reads `hide` conditions', () => {
		const controllers = findDisplayControllers(
			[
				{ displayName: 'Mode', name: 'mode', type: 'options', options: [], default: 'a' },
				{
					displayName: 'Token',
					name: 'token',
					type: 'string',
					displayOptions: { hide: { mode: ['none'] } },
					default: '',
				},
			],
			['token'],
		);

		expect(controllers).toEqual(new Set(['mode']));
	});

	it('returns nothing when the exported field is always visible', () => {
		expect(findDisplayControllers(postgresLike, ['host'])).toEqual(new Set());
	});

	it('returns nothing for a name that is not in the type', () => {
		expect(findDisplayControllers(postgresLike, ['doesNotExist'])).toEqual(new Set());
	});

	it('excludes a controller whose type is not boolean, number, options or multiOptions', () => {
		const controllers = findDisplayControllers(
			[
				{ displayName: 'Region', name: 'region', type: 'string', default: '' },
				{
					displayName: 'Key',
					name: 'key',
					type: 'string',
					displayOptions: { show: { region: ['eu'] } },
					default: '',
				},
			],
			['key'],
		);

		expect(controllers).toEqual(new Set());
	});

	it('excludes a password field even when its type would qualify', () => {
		const controllers = findDisplayControllers(
			[
				{
					displayName: 'Pin',
					name: 'pin',
					type: 'number',
					typeOptions: { password: true },
					default: 0,
				},
				{
					displayName: 'Key',
					name: 'key',
					type: 'string',
					displayOptions: { show: { pin: [1] } },
					default: '',
				},
			],
			['key'],
		);

		expect(controllers).toEqual(new Set());
	});

	it('still walks through a non-qualifying controller to reach a qualifying one', () => {
		const controllers = findDisplayControllers(
			[
				{ displayName: 'Toggle', name: 'toggle', type: 'boolean', default: false },
				{
					displayName: 'Label',
					name: 'label',
					type: 'string',
					displayOptions: { show: { toggle: [true] } },
					default: '',
				},
				{
					displayName: 'Key',
					name: 'key',
					type: 'string',
					displayOptions: { show: { label: ['x'] } },
					default: '',
				},
			],
			['key'],
		);

		expect(controllers).toEqual(new Set(['toggle']));
	});

	it('terminates on a cycle in displayOptions', () => {
		const controllers = findDisplayControllers(
			[
				{
					displayName: 'A',
					name: 'a',
					type: 'boolean',
					displayOptions: { show: { b: [true] } },
					default: false,
				},
				{
					displayName: 'B',
					name: 'b',
					type: 'boolean',
					displayOptions: { show: { a: [true] } },
					default: false,
				},
			],
			['a'],
		);

		expect(controllers).toEqual(new Set(['a', 'b']));
	});

	it('ignores display keys that are not field names, such as @version', () => {
		const controllers = findDisplayControllers(
			[
				{
					displayName: 'Key',
					name: 'key',
					type: 'string',
					displayOptions: { show: { '@version': [1] } },
					default: '',
				},
			],
			['key'],
		);

		expect(controllers).toEqual(new Set());
	});
});

describe('isPlainControllerValue', () => {
	it.each([true, false, 0, 5432, 'require', ['a', 'b']])('accepts %j', (value) => {
		expect(isPlainControllerValue(value)).toBe(true);
	});

	it.each([null, undefined, {}, [1, {}], [['x']]])('rejects %j', (value) => {
		expect(isPlainControllerValue(value)).toBe(false);
	});
});
