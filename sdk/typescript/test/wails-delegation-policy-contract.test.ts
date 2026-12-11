// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
