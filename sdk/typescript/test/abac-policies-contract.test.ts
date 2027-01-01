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
 * ABAC policies REST contract tests.
 *
 * For every /v1/abac/policies route the tests pin the HTTP verb, the path and
 * the tenant_id query, and that the policy document travels verbatim both
 * ways: its keys (apiVersion, metadata.labels and the rest) are the document's
 * own and are never case-converted.
 */

/// <reference types="vite/client" />
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { FeatureDisabledError } from '../src/errors.js';
import { RestClient } from '../src/rest.js';
import { isABACPolicyEnabled, type ABACPolicy } from '../src/types.js';

interface CapturedRequest {
    url: string;
    path: string;
    method: string;
    body: unknown;
}

interface RouteResponse {
    status?: number;
    body?: unknown;
}

function installRouter(routes: Record<string, RouteResponse>): {
    calls: CapturedRequest[];
} {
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
            calls.push({ url, path, method, body });

            const route = routes[`${method} ${path}`];
            const status = route?.status ?? 200;
            const respBody = route?.body ?? {};
            return new Response(status === 204 ? null : JSON.stringify(respBody), {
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

function query(call: CapturedRequest): Record<string, string> {
    return Object.fromEntries(new URL(call.url).searchParams.entries());
}

const POLICY: ABACPolicy = {
    apiVersion: 'abac.qrdb.io/v1',
    kind: 'Policy',
    metadata: {
        name: 'deny-secrets',
        tenant: 'acme',
        description: 'auditors never read secrets',
        labels: { team_name: 'security' },
        priority: 10,
    },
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
    metadata: {
        ...POLICY.metadata,
        created: '2026-12-05T00:00:00Z',
        updated: '2026-12-05T00:00:00Z',
    },
};

describe('ABAC policies REST contract', () => {
    beforeEach(() => vi.unstubAllGlobals());

    it('create posts the document verbatim and returns the stored one', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({ 'POST /v1/abac/policies': { status: 201, body: STORED } });
        const got = await client.abacPolicies.create(POLICY);
        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('POST');
        expect(calls[0].path).toBe('/v1/abac/policies');
        expect(calls[0].body).toEqual(POLICY);
        expect(got).toEqual(STORED);
    });

    it('create surfaces the duplicate-name refusal', async () => {
        const client = await connectedClient();
        installRouter({ 'POST /v1/abac/policies': { status: 409, body: { error: 'policy already exists' } } });
        await expect(client.abacPolicies.create(POLICY)).rejects.toThrow();
    });

    it('get reads /v1/abac/policies/{name} with the tenant_id query', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({ 'GET /v1/abac/policies/deny-secrets': { body: STORED } });
        const got = await client.abacPolicies.get('deny-secrets', 'acme');
        expect(calls[0].method).toBe('GET');
        expect(calls[0].path).toBe('/v1/abac/policies/deny-secrets');
        expect(query(calls[0])).toEqual({ tenant_id: 'acme' });
        expect(got).toEqual(STORED);
    });

    it('get without a tenant sends no query', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({ 'GET /v1/abac/policies/deny-secrets': { body: STORED } });
        await client.abacPolicies.get('deny-secrets');
        expect(query(calls[0])).toEqual({});
    });

    it('list unwraps policies and keeps each document verbatim', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({ 'GET /v1/abac/policies': { body: { policies: [STORED], total: 1 } } });
        const got = await client.abacPolicies.list({ tenantId: 'acme' });
        expect(calls[0].method).toBe('GET');
        expect(calls[0].path).toBe('/v1/abac/policies');
        expect(query(calls[0])).toEqual({ tenant_id: 'acme' });
        expect(got).toEqual({ policies: [STORED], total: 1 });
        expect(isABACPolicyEnabled(got.policies[0])).toBe(false);
    });

    it('list sends the page size and token and returns the next token and the total', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({
            'GET /v1/abac/policies': { body: { policies: [STORED], next_page_token: 'tok-2', total: 7 } },
        });
        const got = await client.abacPolicies.list({ pageSize: 1, pageToken: 'tok-1' });
        expect(query(calls[0])).toEqual({ page_size: '1', page_token: 'tok-1' });
        expect(got).toEqual({ policies: [STORED], nextPageToken: 'tok-2', total: 7 });
    });

    it('list refuses an unpaged list, which carries policies and no total', async () => {
        const client = await connectedClient();
        installRouter({ 'GET /v1/abac/policies': { body: { policies: [STORED] } } });
        await expect(client.abacPolicies.list({ pageSize: 1 })).rejects.toBeInstanceOf(FeatureDisabledError);
    });

    it('list tolerates a null policies array', async () => {
        const client = await connectedClient();
        installRouter({ 'GET /v1/abac/policies': { body: { policies: null, total: 0 } } });
        expect(await client.abacPolicies.list()).toEqual({ policies: [], total: 0 });
    });

    it('update puts the document to its own name', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({ 'PUT /v1/abac/policies/deny-secrets': { body: STORED } });
        const got = await client.abacPolicies.update(POLICY);
        expect(calls[0].method).toBe('PUT');
        expect(calls[0].path).toBe('/v1/abac/policies/deny-secrets');
        expect(calls[0].body).toEqual(POLICY);
        expect(got).toEqual(STORED);
    });

    it('delete sends DELETE with the tenant_id query and no body', async () => {
        const client = await connectedClient();
        const { calls } = installRouter({ 'DELETE /v1/abac/policies/deny-secrets': { status: 204 } });
        await client.abacPolicies.delete('deny-secrets', 'acme');
        expect(calls[0].method).toBe('DELETE');
        expect(calls[0].path).toBe('/v1/abac/policies/deny-secrets');
        expect(query(calls[0])).toEqual({ tenant_id: 'acme' });
        expect(calls[0].body).toBeUndefined();
    });

    it('delete surfaces the not-found refusal', async () => {
        const client = await connectedClient();
        installRouter({ 'DELETE /v1/abac/policies/gone': { status: 404, body: { error: 'policy not found' } } });
        await expect(client.abacPolicies.delete('gone')).rejects.toThrow();
    });

    it('isABACPolicyEnabled treats an absent enabled as enabled', () => {
        expect(isABACPolicyEnabled({ ...POLICY, spec: { ...POLICY.spec, enabled: undefined } })).toBe(true);
        expect(isABACPolicyEnabled(POLICY)).toBe(false);
    });
});
