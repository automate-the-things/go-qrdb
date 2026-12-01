/**
 * ABAC policy and authorize wire contract.
 *
 * /v1/abac/policies carries the policy document's own JSON
 * (pkg/auth/abac.Policy): apiVersion, kind, metadata and spec, with label and
 * match maps whose keys are the operator's. The client sends and reads it
 * verbatim, never case-transformed. POST /permissions/authorize takes
 * {resource, action, identity?} and answers {allowed, reason?}
 * (pkg/api/rest/handlers_roles.go). REST only: the desktop has no binding.
 */
import { describe, it, expect, vi, afterEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import { WailsClient } from '../src/wails.js';
import type { AbacPolicy } from '../src/types.js';

interface Call {
    url: string;
    method: string;
    body: string;
}

function jsonResponse(body: unknown, status = 200): Response {
    if (status === 204) return new Response(null, { status });
    return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
}

async function connected(onFetch: (call: Call) => { body?: unknown; status?: number }): Promise<{ client: RestClient; calls: Call[] }> {
    const calls: Call[] = [];
    vi.stubGlobal('fetch', async () => jsonResponse({ status: 'ok' }));
    const client = new RestClient('https://localhost:63002');
    await client.connection.connect('https://localhost:63002');
    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => {
        const call = { url: String(input), method: init?.method ?? 'GET', body: String(init?.body ?? '') };
        calls.push(call);
        const r = onFetch(call);
        return jsonResponse(r.body, r.status ?? 200);
    });
    return { client, calls };
}

const POLICY: AbacPolicy = {
    apiVersion: 'abac.qrdb.io/v1',
    kind: 'Policy',
    metadata: { name: 'ops-read', tenant: 'acme', labels: { team_name: 'ops' }, priority: 10 },
    spec: {
        enabled: true,
        subjects: { roles: ['operator'], match: { 'user.dept_code': 'ops' } },
        rules: [
            {
                name: 'read-kv',
                effect: 'allow',
                actions: ['kv:read'],
                resources: ['kv/ops/*'],
                when: [{ expression: 'request.time.hour >= 8' }],
            },
        ],
    },
};

afterEach(() => {
    vi.unstubAllGlobals();
});

describe('policies (REST)', () => {
    it('lists /v1/abac/policies and keeps the document verbatim', async () => {
        const { client, calls } = await connected(() => ({ body: { policies: [POLICY] } }));
        const list = await client.policies.list();
        expect(calls[0].method).toBe('GET');
        expect(new URL(calls[0].url).pathname).toBe('/v1/abac/policies');
        expect(list).toEqual([POLICY]);
        expect(list[0].metadata.labels).toEqual({ team_name: 'ops' });
    });

    it('maps an absent list to empty', async () => {
        const { client } = await connected(() => ({ body: { policies: null } }));
        expect(await client.policies.list()).toEqual([]);
    });

    it('reads one policy by its escaped name', async () => {
        const { client, calls } = await connected(() => ({ body: POLICY }));
        const p = await client.policies.get('ops read');
        expect(new URL(calls[0].url).pathname).toBe('/v1/abac/policies/ops%20read');
        expect(p.spec.rules[0].effect).toBe('allow');
    });

    it('creates with a POST of the document verbatim', async () => {
        const { client, calls } = await connected(() => ({ body: POLICY, status: 201 }));
        const stored = await client.policies.create(POLICY);
        expect(calls[0].method).toBe('POST');
        expect(new URL(calls[0].url).pathname).toBe('/v1/abac/policies');
        const sent = JSON.parse(calls[0].body) as Record<string, unknown>;
        expect(sent).toEqual(POLICY);
        expect(sent['api_version']).toBeUndefined();
        expect(stored.metadata.name).toBe('ops-read');
    });

    it('updates with a PUT to the named policy', async () => {
        const { client, calls } = await connected(() => ({ body: POLICY }));
        await client.policies.update('ops-read', POLICY);
        expect(calls[0].method).toBe('PUT');
        expect(new URL(calls[0].url).pathname).toBe('/v1/abac/policies/ops-read');
        expect(JSON.parse(calls[0].body)).toEqual(POLICY);
    });

    it('deletes the named policy', async () => {
        const { client, calls } = await connected(() => ({ status: 204 }));
        await client.policies.delete('ops-read');
        expect(calls[0].method).toBe('DELETE');
        expect(new URL(calls[0].url).pathname).toBe('/v1/abac/policies/ops-read');
    });

    it('surfaces a refusal as an error', async () => {
        const { client } = await connected(() => ({ body: { error: 'policy "x" not found' }, status: 404 }));
        await expect(client.policies.get('x')).rejects.toThrow(/not found/);
    });
});

describe('roles.authorize (REST)', () => {
    it('POSTs the resource and action for the caller', async () => {
        const { client, calls } = await connected(() => ({ body: { allowed: true } }));
        const d = await client.roles.authorize({ resource: 'kv/ops/a', action: 'kv:read' });
        expect(calls[0].method).toBe('POST');
        expect(new URL(calls[0].url).pathname).toBe('/permissions/authorize');
        expect(JSON.parse(calls[0].body)).toEqual({ resource: 'kv/ops/a', action: 'kv:read' });
        expect(d).toEqual({ allowed: true, reason: '' });
    });

    it('sends another identity snake-cased and returns the reason', async () => {
        const { client, calls } = await connected(() => ({ body: { allowed: false, reason: 'no rule allows kv:write' } }));
        const d = await client.roles.authorize({
            resource: 'kv/ops/a',
            action: 'kv:write',
            identity: { subject: 'bob', tenantId: 'acme', roles: ['reader'] },
        });
        expect(JSON.parse(calls[0].body)).toEqual({
            resource: 'kv/ops/a',
            action: 'kv:write',
            identity: { subject: 'bob', tenant_id: 'acme', roles: ['reader'] },
        });
        expect(d).toEqual({ allowed: false, reason: 'no rule allows kv:write' });
    });
});

describe('policies and roles.authorize (Wails)', () => {
    it('calls PolicyBinding with the document verbatim', async () => {
        const PolicyBinding = {
            List: vi.fn(async () => [POLICY]),
            Get: vi.fn(async () => POLICY),
            Create: vi.fn(async () => POLICY),
            Update: vi.fn(async () => POLICY),
            Delete: vi.fn(async () => undefined),
        };
        vi.stubGlobal('window', { go: { main: { PolicyBinding } } });
        const client = new WailsClient();
        const list = await client.policies.list();
        expect(list).toEqual([POLICY]);
        // Keys are the document's own: not camel- or snake-cased.
        expect(list[0].metadata.labels).toEqual({ team_name: 'ops' });
        expect(await client.policies.get('ops-read')).toEqual(POLICY);
        expect(PolicyBinding.Get).toHaveBeenCalledWith('ops-read');
        await client.policies.create(POLICY);
        expect(PolicyBinding.Create).toHaveBeenCalledWith(POLICY);
        await client.policies.update('ops-read', POLICY);
        expect(PolicyBinding.Update).toHaveBeenCalledWith('ops-read', POLICY);
        await client.policies.delete('ops-read');
        expect(PolicyBinding.Delete).toHaveBeenCalledWith('ops-read');
    });

    it('maps a null list to empty and a binding error to an Error', async () => {
        vi.stubGlobal('window', {
            go: { main: { PolicyBinding: { List: async () => null, Get: async () => Promise.reject('policy "x" not found') } } },
        });
        const client = new WailsClient();
        expect(await client.policies.list()).toEqual([]);
        await expect(client.policies.get('x')).rejects.toThrow(/not found/);
    });

    it('authorizes a named identity through RoleBinding.Authorize', async () => {
        const Authorize = vi.fn(async () => ({ allowed: false, reason: 'no rule allows kv:write' }));
        vi.stubGlobal('window', { go: { main: { RoleBinding: { Authorize } } } });
        const client = new WailsClient();
        const d = await client.roles.authorize({
            resource: 'kv/ops/a',
            action: 'kv:write',
            identity: { subject: 'bob', tenantId: 'acme', roles: ['reader'] },
        });
        expect(Authorize).toHaveBeenCalledWith({
            resource: 'kv/ops/a',
            action: 'kv:write',
            identity: { subject: 'bob', tenantID: 'acme', roles: ['reader'] },
        });
        expect(d).toEqual({ allowed: false, reason: 'no rule allows kv:write' });
    });

    it('passes an omitted identity to the binding, which refuses it', async () => {
        const Authorize = vi.fn(async () => Promise.reject('invalid identity: is required on the desktop'));
        vi.stubGlobal('window', { go: { main: { RoleBinding: { Authorize } } } });
        const client = new WailsClient();
        await expect(client.roles.authorize({ resource: 'r', action: 'a' })).rejects.toThrow(/identity/);
        expect(Authorize).toHaveBeenCalledWith({ resource: 'r', action: 'a' });
    });
});
