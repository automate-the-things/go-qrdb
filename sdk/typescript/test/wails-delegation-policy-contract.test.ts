// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

/**
 * Wire contract for WailsClient.certs delegation-policy methods. They call
 * CertBinding.PutDelegationPolicy / ListDelegationPolicies /
 * DeleteDelegationPolicy (cmd/qrdb/bindings_certs.go) with the same
 * arguments the REST client sends, and a rejected binding call rejects:
 * a refusal is never resolved to an empty list.
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installCertBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { CertBinding: binding } } });
}

describe('WailsClient certs delegation policies', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('putDelegationPolicy forwards {principal, scope, ttl} verbatim', async () => {
        const put = vi.fn<BindingFn>(async () => ({
            tenantID: 'acme', principal: 'svc-ci', scope: ['kv:read'], ttl: '2h0m0s',
        }));
        installCertBinding({ PutDelegationPolicy: put });

        const p = await new WailsClient().certs.putDelegationPolicy({ principal: 'svc-ci', scope: ['kv:read'], ttl: '2h' });

        expect(put).toHaveBeenCalledWith({ principal: 'svc-ci', scope: ['kv:read'], ttl: '2h' });
        expect(p).toEqual({ tenantID: 'acme', principal: 'svc-ci', scope: ['kv:read'], ttl: '2h0m0s' });
    });

    it('listDelegationPolicies decodes the binding list keeping tenantID', async () => {
        const list = vi.fn<BindingFn>(async () => [
            { tenantID: 'acme', principal: 'svc-ci', scope: ['kv:read'], ttl: '1h0m0s' },
        ]);
        installCertBinding({ ListDelegationPolicies: list });

        const out = await new WailsClient().certs.listDelegationPolicies();

        expect(list).toHaveBeenCalledWith();
        expect(out).toEqual([{ tenantID: 'acme', principal: 'svc-ci', scope: ['kv:read'], ttl: '1h0m0s' }]);
    });

    it('listDelegationPolicies maps a null binding answer to []', async () => {
        installCertBinding({ ListDelegationPolicies: async () => null });
        await expect(new WailsClient().certs.listDelegationPolicies()).resolves.toEqual([]);
    });

    it('a rejected ListDelegationPolicies rejects, never resolves to []', async () => {
        installCertBinding({
            ListDelegationPolicies: async () => {
                throw new Error('service: delegation denied: system tenant cannot delegate');
            },
        });
        await expect(new WailsClient().certs.listDelegationPolicies()).rejects.toThrow(/delegation denied/);
    });

    it('deleteDelegationPolicy forwards the principal unescaped', async () => {
        const del = vi.fn<BindingFn>(async () => undefined);
        installCertBinding({ DeleteDelegationPolicy: del });

        await new WailsClient().certs.deleteDelegationPolicy('svc/ci bot');

        expect(del).toHaveBeenCalledWith('svc/ci bot');
    });

    it('a rejected PutDelegationPolicy rejects with the server reason', async () => {
        installCertBinding({
            PutDelegationPolicy: async () => {
                throw new Error('invalid parameter ttl');
            },
        });
        await expect(new WailsClient().certs.putDelegationPolicy({ principal: 'svc', scope: [], ttl: 'x' }))
            .rejects.toThrow(/invalid parameter ttl/);
    });
});
