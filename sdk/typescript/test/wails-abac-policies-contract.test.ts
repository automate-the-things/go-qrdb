// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/**
 * WailsClient ABAC policies contract: each method calls the matching
 * ABACPolicyBinding method with the Go argument order (tenantID before
 * name) and passes the policy document through verbatim both ways.
 */

/// <reference types="vite/client" />
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import type { Client } from '../src/interfaces.js';
import type { ABACPolicy } from '../src/types.js';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { ABACPolicyBinding: binding } } });
}

const POLICY: ABACPolicy = {
    apiVersion: 'abac.qrdb.io/v1',
    kind: 'Policy',
    metadata: { name: 'deny-secrets', tenant: 'acme', labels: { team_name: 'security' } },
    spec: {
        enabled: false,
        subjects: { roles: ['auditor'] },
        rules: [
            { name: 'deny-secrets', effect: 'deny', actions: ['read'], resources: ['/secrets/**'] },
        ],
    },
};

const STORED: ABACPolicy = {
    ...POLICY,
    metadata: { ...POLICY.metadata, created: '2026-12-05T00:00:00Z', updated: '2026-12-05T00:00:00Z' },
};

describe('WailsClient abacPolicies', () => {
    beforeEach(() => vi.unstubAllGlobals());
    afterEach(() => vi.unstubAllGlobals());

    it('is reachable through the shared Client interface', () => {
        installBinding({});
        const client: Client = new WailsClient();
        expect(typeof client.abacPolicies.list).toBe('function');
    });

    it('create passes the document verbatim and returns the stored one', async () => {
        const Create = vi.fn(async () => STORED);
        installBinding({ Create });
        const got = await new WailsClient().abacPolicies.create(POLICY);
        expect(Create).toHaveBeenCalledWith(POLICY);
        expect(got).toEqual(STORED);
    });

    it('get calls Get(tenantID, name)', async () => {
        const Get = vi.fn(async () => STORED);
        installBinding({ Get });
        const client = new WailsClient();
        expect(await client.abacPolicies.get('deny-secrets', 'acme')).toEqual(STORED);
        expect(Get).toHaveBeenCalledWith('acme', 'deny-secrets');
        await client.abacPolicies.get('deny-secrets');
        expect(Get).toHaveBeenLastCalledWith('', 'deny-secrets');
    });

    it('list calls List(tenantID, pageSize, pageToken) and tolerates null', async () => {
        const List = vi.fn(async () => ({ policies: [STORED], next_page_token: 'tok-2', total: 7 }));
        installBinding({ List });
        const client = new WailsClient();
        expect(await client.abacPolicies.list({ tenantId: 'acme', pageSize: 1, pageToken: 'tok-1' }))
            .toEqual({ policies: [STORED], nextPageToken: 'tok-2', total: 7 });
        expect(List).toHaveBeenCalledWith('acme', 1, 'tok-1');
        List.mockResolvedValueOnce({ policies: null, total: 0 } as never);
        expect(await client.abacPolicies.list()).toEqual({ policies: [], total: 0 });
        expect(List).toHaveBeenLastCalledWith('', 0, '');
    });

    it('update passes the document verbatim', async () => {
        const Update = vi.fn(async () => STORED);
        installBinding({ Update });
        expect(await new WailsClient().abacPolicies.update(POLICY)).toEqual(STORED);
        expect(Update).toHaveBeenCalledWith(POLICY);
    });

    it('delete calls Delete(tenantID, name)', async () => {
        const Delete = vi.fn(async () => undefined);
        installBinding({ Delete });
        await new WailsClient().abacPolicies.delete('deny-secrets', 'acme');
        expect(Delete).toHaveBeenCalledWith('acme', 'deny-secrets');
    });

    it('a binding rejection reaches the caller as an Error', async () => {
        installBinding({ Delete: async () => { throw 'policy not found'; } });
        await expect(new WailsClient().abacPolicies.delete('gone')).rejects.toThrow(/not found/);
    });
});
