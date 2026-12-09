/**
 * Wails tenants.update contract: the desktop TenantBinding.Update takes the
 * tenant id and sdk/go/transport UpdateTenantRequest, whose descriptive
 * fields are description (*string; "" clears) and metadata
 * (map[string]string; {} clears). Metadata keys are operator data: the
 * client must not case-convert them in either direction.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installTenantBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { TenantBinding: binding } } });
}

describe('WailsClient tenants.update', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('Update receives tenant id and snake_case body with metadata keys untouched', async () => {
        const Update = vi.fn(async (..._args: unknown[]): Promise<unknown> => ({ tenant: { id: 't1' } }));
        installTenantBinding({ Update });

        await new WailsClient().tenants.update('t1', {
            isolationType: 'barrier',
            description: 'Billing tenant',
            metadata: { costCenter: 'cc-1', cost_center: 'cc-2' },
        });

        expect(Update).toHaveBeenCalledTimes(1);
        expect(Update.mock.calls[0][0]).toBe('t1');
        expect(Update.mock.calls[0][1]).toEqual({
            isolation_type: 'barrier',
            description: 'Billing tenant',
            metadata: { costCenter: 'cc-1', cost_center: 'cc-2' },
        });
    });

    it('Update sends "" and {} to clear', async () => {
        const Update = vi.fn(async (..._args: unknown[]): Promise<unknown> => ({ tenant: { id: 't1' } }));
        installTenantBinding({ Update });

        await new WailsClient().tenants.update('t1', { description: '', metadata: {} });

        const sent = Update.mock.calls[0][1] as Record<string, unknown>;
        expect(Object.keys(sent)).toEqual(expect.arrayContaining(['description', 'metadata']));
        expect(sent.description).toBe('');
        expect(sent.metadata).toEqual({});
    });

    it("the result's metadata keys are not camel-cased", async () => {
        const Update = vi.fn(async (..._args: unknown[]): Promise<unknown> => ({
            tenant: {
                id: 't1',
                isolation_type: 'barrier',
                description: 'd',
                metadata: { cost_center: 'cc-2', costCenter: 'cc-1' },
            },
        }));
        installTenantBinding({ Update });

        const resp = await new WailsClient().tenants.update('t1', { description: 'd' });

        expect(resp.tenant.isolationType).toBe('barrier');
        expect(resp.tenant.description).toBe('d');
        expect(resp.tenant.metadata).toEqual({ cost_center: 'cc-2', costCenter: 'cc-1' });
    });
});
