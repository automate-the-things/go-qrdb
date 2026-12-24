/**
 * Wire shapes of the built-in role reconcile reports, shared by the REST and
 * Wails clients.
 *
 * Every list in both reports is `omitempty` on the server, so a list the
 * server had nothing to put in arrives absent. These helpers take the
 * camelCase form (after the snake-to-camel transform) and turn each absent
 * list into `[]`, so a caller never tests for `undefined`.
 */

import type {
    ReconcileAllTenantsRolesResponse,
    ReconcileRolesResponse,
    RoleReconcileFailedTenant,
    RoleReconcileResult,
    RoleReconcileSkippedTenant,
} from './types.js';

/** One changed role as it arrives: `added`/`removed` may be absent. */
export interface RoleReconcileResultWire {
    readonly roleId: string;
    readonly name: string;
    readonly created?: boolean;
    readonly added?: readonly string[];
    readonly removed?: readonly string[];
}

/** One tenant's report as it arrives: `roles` may be absent. */
export interface ReconcileRolesWire {
    readonly tenantId: string;
    readonly roles?: readonly RoleReconcileResultWire[];
}

/** The all-tenant report as it arrives: each list may be absent. */
export interface ReconcileAllTenantsRolesWire {
    readonly tenants?: readonly ReconcileRolesWire[];
    readonly skipped?: readonly RoleReconcileSkippedTenant[];
    readonly failed?: readonly RoleReconcileFailedTenant[];
}

function roleReconcileResultFromWire(w: RoleReconcileResultWire): RoleReconcileResult {
    return {
        roleId: w.roleId,
        name: w.name,
        created: w.created ?? false,
        added: w.added ?? [],
        removed: w.removed ?? [],
    };
}

/** Normalizes one tenant's reconcile report. */
export function reconcileRolesFromWire(w: ReconcileRolesWire): ReconcileRolesResponse {
    return {
        tenantId: w.tenantId,
        roles: (w.roles ?? []).map(roleReconcileResultFromWire),
    };
}

/** Normalizes the all-tenant reconcile report. */
export function reconcileAllTenantsRolesFromWire(
    w: ReconcileAllTenantsRolesWire,
): ReconcileAllTenantsRolesResponse {
    return {
        tenants: (w.tenants ?? []).map(reconcileRolesFromWire),
        skipped: w.skipped ?? [],
        failed: w.failed ?? [],
    };
}
