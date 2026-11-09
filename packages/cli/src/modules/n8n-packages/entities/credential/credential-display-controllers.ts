import type { SerializedCredentialData } from '@n8n/api-types';
import type { INodeProperties } from 'n8n-workflow';

import type { CredentialTypes } from '@/credential-types';

import { isExpressionOnly } from './credential-export-policy';

// A secret can never have one of these types, so a value of such a field may travel in a package.
const CONTROLLER_FIELD_TYPES = new Set<INodeProperties['type']>([
	'boolean',
	'number',
	'options',
	'multiOptions',
]);

function isControllerField(property: INodeProperties): boolean {
	return CONTROLLER_FIELD_TYPES.has(property.type) && property.typeOptions?.password !== true;
}

/** Field names that a field's `displayOptions` read. Keys such as `@version` are not field names. */
function displayDependencies(property: INodeProperties): string[] {
	const { show, hide } = property.displayOptions ?? {};
	return [...Object.keys(show ?? {}), ...Object.keys(hide ?? {})].filter(
		(key) => !key.startsWith('@'),
	);
}

/**
 * Returns the names of the plain fields that decide whether the `seedFields` show.
 * Walks up the chain, because a controller can be hidden by another controller.
 * Returns only fields that cannot hold a secret.
 */
export function findDisplayControllers(
	properties: INodeProperties[],
	seedFields: Iterable<string>,
): Set<string> {
	const byName = new Map(properties.map((property) => [property.name, property]));
	const visited = new Set<string>();
	const controllers = new Set<string>();
	const queue = [...seedFields];

	while (queue.length > 0) {
		const name = queue.pop()!;
		if (visited.has(name)) continue;
		visited.add(name);

		const property = byName.get(name);
		if (!property) continue;

		for (const dependency of displayDependencies(property)) {
			const controller = byName.get(dependency);
			if (!controller) continue;
			if (isControllerField(controller)) controllers.add(dependency);
			queue.push(dependency);
		}
	}

	return controllers;
}

/**
 * The fields of a credential type, with the fields of its parent types.
 * A field of the type replaces a parent field of the same name.
 * Returns `undefined` when this instance does not know the type.
 */
export function resolveCredentialProperties(
	credentialTypes: CredentialTypes,
	typeName: string,
): INodeProperties[] | undefined {
	if (!credentialTypes.recognizes(typeName)) return undefined;

	// `getParentTypes` lists the nearest parent first, so reverse it to apply the farthest first.
	const lineage = [...credentialTypes.getParentTypes(typeName).reverse(), typeName];
	const byName = new Map<string, INodeProperties>();
	for (const name of lineage) {
		if (!credentialTypes.recognizes(name)) continue;
		for (const property of credentialTypes.getByName(name).properties) {
			byName.set(property.name, property);
		}
	}
	return [...byName.values()];
}

/** The value shapes that the fields of a controller type can hold. */
export function isPlainControllerValue(
	value: unknown,
): value is string | number | boolean | string[] {
	if (typeof value === 'boolean' || typeof value === 'number' || typeof value === 'string') {
		return true;
	}
	return Array.isArray(value) && value.every((entry) => typeof entry === 'string');
}

/**
 * Keeps the values that may travel in a package: expressions, and plain values of fields that
 * decide which expression fields show. Drops every other value. Without the credential type
 * (`properties` is `undefined`), only expressions stay.
 */
export function keepConfirmedCredentialData(
	data: SerializedCredentialData,
	properties: INodeProperties[] | undefined,
): { data: SerializedCredentialData | undefined; dropped: string[] } {
	const expressionKeys = Object.keys(data).filter((key) => isExpressionOnly(data[key]));
	const controllers =
		properties === undefined
			? new Set<string>()
			: findDisplayControllers(properties, expressionKeys);

	const kept: SerializedCredentialData = {};
	const dropped: string[] = [];
	for (const [key, value] of Object.entries(data)) {
		if (expressionKeys.includes(key) || (controllers.has(key) && isPlainControllerValue(value))) {
			kept[key] = value;
		} else {
			dropped.push(key);
		}
	}

	return { data: Object.keys(kept).length > 0 ? kept : undefined, dropped };
}
