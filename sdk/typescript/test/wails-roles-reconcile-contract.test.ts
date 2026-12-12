/**
 * Wails contract of the built-in role reconcile calls (row #1893):
 * `WailsClient.roles.reconcileBuiltIn` and `reconcileBuiltInAllTenants`
 * against `RoleBinding.Reconcile` and `RoleBinding.ReconcileAllTenants`
 * (cmd/qrdb/bindings_roles.go), over fake bindings.
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installRoleBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { RoleBinding: binding } } });
}

describe('WailsClient roles reconcile', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('reconcileBuiltIn(tenant) calls Reconcile with {tenant_id} and maps the report', async () => {
        const reconcile = vi.fn(async () => ({
            tenant_id: 'acme',
            roles: [
                { role_id: 'r-admin', name: 'admin', created: false, added: ['certs:issue'], removed: ['certs:generate'] },
                { role_id: 'r-auditor', name: 'auditor', created: true, added: ['audit:read'] },
            ],
        }));
        installRoleBinding({ Reconcile: reconcile });
        const got = await new WailsClient().roles.reconcileBuiltIn('acme');
        expect(reconcile).toHaveBeenCalledWith({ tenant_id: 'acme' });
        expect(got).toEqual({
            tenantId: 'acme',
            roles: [
                { roleId: 'r-admin', name: 'admin', created: false, added: ['certs:issue'], removed: ['certs:generate'] },
                { roleId: 'r-auditor', name: 'auditor', created: true, added: ['audit:read'], removed: [] },
            ],
        });
    });

    it('reconcileBuiltIn() sends no tenant_id; an absent roles list is []', async () => {
        const reconcile = vi.fn(async () => ({ tenant_id: 'system' }));
        installRoleBinding({ Reconcile: reconcile });
        const got = await new WailsClient().roles.reconcileBuiltIn();
        expect(reconcile).toHaveBeenCalledWith({});
        expect(got).toEqual({ tenantId: 'system', roles: [] });
    });

    it('reconcileBuiltInAllTenants calls ReconcileAllTenants with no argument and maps the pass', async () => {
        const all = vi.fn(async () => ({
            tenants: [{ tenant_id: 'system' }, { tenant_id: 'acme', roles: [{ role_id: 'r-admin', name: 'admin', created: false, added: ['certs:issue'] }] }],
            skipped: [{ tenant_id: 'vault', reason: 'sealed', detail: 'barrier sealed' }],
            failed: [{ tenant_id: 'broken', error: 'storage unavailable' }],
        }));
        installRoleBinding({ ReconcileAllTenants: all });
        const got = await new WailsClient().roles.reconcileBuiltInAllTenants();
        expect(all).toHaveBeenCalledWith();
        expect(got).toEqual({
            tenants: [
                { tenantId: 'system', roles: [] },
                { tenantId: 'acme', roles: [{ roleId: 'r-admin', name: 'admin', created: false, added: ['certs:issue'], removed: [] }] },
            ],
            skipped: [{ tenantId: 'vault', reason: 'sealed', detail: 'barrier sealed' }],
            failed: [{ tenantId: 'broken', error: 'storage unavailable' }],
        });
    });

    it('reconcileBuiltInAllTenants turns a null or empty report into empty lists', async () => {
        installRoleBinding({ ReconcileAllTenants: async () => ({ tenants: null }) });
        const got = await new WailsClient().roles.reconcileBuiltInAllTenants();
        expect(got).toEqual({ tenants: [], skipped: [], failed: [] });
    });

    it('a binding rejection propagates with the server message', async () => {
        installRoleBinding({
            ReconcileAllTenants: async () => {
                throw new Error('permission denied: roles:reconcile_all');
            },
        });
        await expect(new WailsClient().roles.reconcileBuiltInAllTenants()).rejects.toThrow('roles:reconcile_all');
    });
});
