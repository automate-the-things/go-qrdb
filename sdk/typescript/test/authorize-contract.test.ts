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
 * roles.authorize contract tests.
 *
 * REST: POST /permissions/authorize with the server's exact body
 * ({identity?: {subject, tenant_id, roles?}, resource, action}); a denial is
 * a resolved decision, a refused question (4xx) is a thrown error.
 * Wails: RoleBinding.Authorize receives the request and its decision is
 * returned unchanged.
 */

/// <reference types="vite/client" />
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import { WailsClient } from '../src/wails.js';

interface CapturedRequest {
    path: string;
    method: string;
    body: unknown;
}

interface RouteResponse {
    status?: number;
    body?: unknown;
}

function installRouter(routes: Record<string, RouteResponse>): { calls: CapturedRequest[] } {
    const calls: CapturedRequest[] = [];
    vi.stubGlobal(
        'fetch',
        async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
            const url = typeof input === 'string' ? input : (input as URL).toString();
            const method = init?.method ?? 'GET';
            const path = new URL(url).pathname;
            let body: unknown;
            if (init?.body && typeof init.body === 'string') {
                try { body = JSON.parse(init.body); } catch { body = init.body; }
            }
            calls.push({ path, method, body });
            const route = routes[`${method} ${path}`];
            const status = route?.status ?? 200;
            return new Response(JSON.stringify(route?.body ?? {}), {
                status,
                headers: { 'Content-Type': 'application/json' },
            });
        },
    );
    return { calls };
}

async function connectedClient(): Promise<RestClient> {
    installRouter({ 'GET /health': { body: { status: 'ok' } } });
    const client = new RestClient('https://localhost:63002');
    await client.connection.connect('https://localhost:63002');
    return client;
}

describe('RestClient roles.authorize', () => {
    beforeEach(() => vi.unstubAllGlobals());
    afterEach(() => vi.unstubAllGlobals());

    it('POSTs the identity with tenant_id and returns an allow', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({
            'POST /permissions/authorize': { body: { allowed: true } },
        });

        const got = await client.roles.authorize({
            identity: { subject: 'bob', tenant_id: 'acme', roles: ['reader'] },
            resource: 'kv',
            action: 'get',
        });

        expect(got).toEqual({ allowed: true });
        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('POST');
        expect(calls[0].path).toBe('/permissions/authorize');
        expect(calls[0].body).toEqual({
            identity: { subject: 'bob', tenant_id: 'acme', roles: ['reader'] },
            resource: 'kv',
            action: 'get',
        });
    });

    it('omits identity when absent (the caller) and returns a denial with its reason', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({
            'POST /permissions/authorize': { body: { allowed: false, reason: 'no grant for kv:put' } },
        });

        const got = await client.roles.authorize({ resource: 'kv', action: 'put' });

        expect(got).toEqual({ allowed: false, reason: 'no grant for kv:put' });
        expect(calls[0].body).toEqual({ resource: 'kv', action: 'put' });
    });

    it('omits empty roles from the identity', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({
            'POST /permissions/authorize': { body: { allowed: false } },
        });

        const got = await client.roles.authorize({
            identity: { subject: 'bob', tenant_id: 'acme', roles: [] },
            resource: 'kv',
            action: 'put',
        });

        expect(got).toEqual({ allowed: false });
        expect(calls[0].body).toEqual({
            identity: { subject: 'bob', tenant_id: 'acme' },
            resource: 'kv',
            action: 'put',
        });
    });

    it('throws when the server refuses the question (403)', async () => {
        const client = await connectedClient();
        installRouter({
            'POST /permissions/authorize': {
                status: 403,
                body: { error: 'permission denied: permissions:resolve' },
            },
        });

        await expect(
            client.roles.authorize({
                identity: { subject: 'bob', tenant_id: 'acme' },
                resource: 'kv',
                action: 'get',
            }),
        ).rejects.toThrow();
    });
});

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installRoleBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { RoleBinding: binding } } });
}

describe('WailsClient roles.authorize', () => {
    beforeEach(() => vi.unstubAllGlobals());
    afterEach(() => vi.unstubAllGlobals());

    it('calls RoleBinding.Authorize with the request and returns its decision', async () => {
        const authorize = vi.fn<BindingFn>().mockResolvedValue({ allowed: false, reason: 'no grant' });
        installRoleBinding({ Authorize: authorize });
        const req = {
            identity: { subject: 'bob', tenant_id: 'acme', roles: ['reader'] },
            resource: 'kv',
            action: 'put',
        };

        const got = await new WailsClient().roles.authorize(req);

        expect(authorize).toHaveBeenCalledTimes(1);
        expect(authorize).toHaveBeenCalledWith(req);
        expect(got).toEqual({ allowed: false, reason: 'no grant' });
    });

    it('a binding rejection (refused question) propagates', async () => {
        installRoleBinding({ Authorize: vi.fn<BindingFn>().mockRejectedValue(new Error('invalid identity')) });

        await expect(
            new WailsClient().roles.authorize({ resource: 'kv', action: 'get' }),
        ).rejects.toThrow('invalid identity');
    });
});
