/**
 * Per-user sign-in factor and tenant delegation-policy wire contract.
 *
 * /v1/users/factors/* (pkg/api/rest/handlers_user_auth_factor.go) carries
 * sdk/go/transport AuthFactorRecord and its requests: snake_case keys, the
 * credential bytes as base64, and a metadata map whose keys are the
 * enroller's (never case-transformed). /certs/delegate/policies
 * (handlers_delegation_policy.go) carries {principal, scope, ttl} and answers
 * {tenantID, principal, scope, ttl}. REST only: the desktop has no binding.
 */
import { describe, it, expect, vi, afterEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import { WailsClient } from '../src/wails.js';
import { NotImplementedError } from '../src/index.js';

interface Call {
    url: string;
    method: string;
    body: string;
}

function jsonResponse(body: unknown, status = 200): Response {
    if (status === 204) return new Response(null, { status });
    return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
}

async function connected(
    onFetch: (call: Call) => { body?: unknown; raw?: string; status?: number },
): Promise<{ client: RestClient; calls: Call[] }> {
    const calls: Call[] = [];
    vi.stubGlobal('fetch', async () => jsonResponse({ status: 'ok' }));
    const client = new RestClient('https://localhost:63002');
    await client.connection.connect('https://localhost:63002');
    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit) => {
        const call = { url: String(input), method: init?.method ?? 'GET', body: String(init?.body ?? '') };
        calls.push(call);
        const r = onFetch(call);
        if (r.raw !== undefined) {
            return new Response(r.raw, { status: r.status ?? 200, headers: { 'Content-Type': 'application/json' } });
        }
        return jsonResponse(r.body, r.status ?? 200);
    });
    return { client, calls };
}

const WIRE_FACTOR = {
    id: 'f-1',
    user_id: 7,
    type: 'fido2',
    label: 'YubiKey',
    credential: 'AQID',
    metadata: { aaguid_Hex: 'ee88' },
    registered_at: '2026-11-01T10:00:00Z',
    last_used_at: '2026-11-02T10:00:00Z',
    created_by: 'admin',
};

const FACTOR = {
    id: 'f-1',
    userId: '7',
    type: 'fido2',
    label: 'YubiKey',
    credential: 'AQID',
    metadata: { aaguid_Hex: 'ee88' },
    registeredAt: '2026-11-01T10:00:00Z',
    lastUsedAt: '2026-11-02T10:00:00Z',
    createdBy: 'admin',
};

afterEach(() => {
    vi.unstubAllGlobals();
});

describe('userFactors (REST)', () => {
    it('lists a user factors with the set version, metadata keys unchanged', async () => {
        const { client, calls } = await connected(() => ({ body: { factors: [WIRE_FACTOR], total: 1, factor_set_version: 4 } }));
        const list = await client.userFactors.list('7');
        const url = new URL(calls[0].url);
        expect(calls[0].method).toBe('GET');
        expect(url.pathname).toBe('/v1/users/factors/list');
        expect(url.searchParams.get('user_id')).toBe('7');
        expect(list).toEqual({ factors: [FACTOR], total: 1, factorSetVersion: 4 });
    });

    it('maps an absent list to empty', async () => {
        const { client } = await connected(() => ({ body: { factors: null, total: 0, factor_set_version: 0 } }));
        expect((await client.userFactors.list('7')).factors).toEqual([]);
    });

    it('reads one factor by its escaped id', async () => {
        const { client, calls } = await connected(() => ({ body: { factor: WIRE_FACTOR } }));
        const f = await client.userFactors.get('f 1');
        expect(new URL(calls[0].url).pathname).toBe('/v1/users/factors/f%201');
        expect(f).toEqual(FACTOR);
    });

    it('adds a factor with snake_case keys and the guard fields', async () => {
        const { client, calls } = await connected(() => ({ body: { factor: WIRE_FACTOR, factor_set_version: 5 }, status: 201 }));
        const r = await client.userFactors.add({
            userId: '7',
            type: 'fido2',
            label: 'YubiKey',
            credential: 'AQID',
            metadata: { aaguid_Hex: 'ee88' },
            ifNoActiveType: true,
            expectedFactorSetVersion: 4,
        });
        expect(calls[0].method).toBe('POST');
        expect(new URL(calls[0].url).pathname).toBe('/v1/users/factors');
        expect(JSON.parse(calls[0].body)).toEqual({
            user_id: 7,
            type: 'fido2',
            label: 'YubiKey',
            credential: 'AQID',
            metadata: { aaguid_Hex: 'ee88' },
            if_no_active_type: true,
            expected_factor_set_version: 4,
        });
        expect(r).toEqual({ factor: FACTOR, factorSetVersion: 5 });
    });

    it('relabels with a PUT of the label', async () => {
        const { client, calls } = await connected(() => ({ body: { factor: { ...WIRE_FACTOR, label: 'Backup key' } } }));
        const f = await client.userFactors.setLabel('f-1', 'Backup key');
        expect(calls[0].method).toBe('PUT');
        expect(new URL(calls[0].url).pathname).toBe('/v1/users/factors/f-1/label');
        expect(JSON.parse(calls[0].body)).toEqual({ label: 'Backup key' });
        expect(f.label).toBe('Backup key');
    });

    it('revokes with a DELETE, force only when asked', async () => {
        const { client, calls } = await connected(() => ({ body: { status: 'revoked' } }));
        await client.userFactors.revoke('f-1');
        await client.userFactors.revoke('f-1', true);
        expect(calls[0].method).toBe('DELETE');
        expect(new URL(calls[0].url).pathname).toBe('/v1/users/factors/f-1');
        expect(new URL(calls[0].url).searchParams.get('force')).toBeNull();
        expect(new URL(calls[1].url).searchParams.get('force')).toBe('true');
    });

    it('deletes the record with a POST of the factor id', async () => {
        const { client, calls } = await connected(() => ({ body: { status: 'deleted' } }));
        await client.userFactors.delete('f-1', true);
        expect(calls[0].method).toBe('POST');
        expect(new URL(calls[0].url).pathname).toBe('/v1/users/factors/delete');
        expect(JSON.parse(calls[0].body)).toEqual({ factor_id: 'f-1', force: true });
    });

    it('rotates to a new factor', async () => {
        const { client, calls } = await connected(() => ({ body: { new_factor: { ...WIRE_FACTOR, id: 'f-2' } } }));
        const f = await client.userFactors.rotate('f-1', { userId: '7', type: 'fido2', credential: 'BAUG' });
        expect(new URL(calls[0].url).pathname).toBe('/v1/users/factors/rotate');
        expect(JSON.parse(calls[0].body)).toEqual({
            old_factor_id: 'f-1',
            new_factor: { user_id: 7, type: 'fido2', credential: 'BAUG' },
        });
        expect(f.id).toBe('f-2');
    });

    // A Snowflake user ID above 2^53-1 has no exact JS number: the SDK keeps it
    // a decimal string and carries the exact digits both ways on the wire.
    const BIG = '120000000000004097';

    it('lists the factors of a user ID above 2^53 for exactly that ID', async () => {
        const raw = `{"factors":[{"id":"f-9","user_id":${BIG},"type":"totp","credential":"AQID","metadata":{"user_id":"5"},"registered_at":"2026-11-01T10:00:00Z"}],"total":1,"factor_set_version":2}`;
        const { client, calls } = await connected(() => ({ raw }));
        const list = await client.userFactors.list(BIG);
        expect(new URL(calls[0].url).searchParams.get('user_id')).toBe(BIG);
        expect(list.factors[0].userId).toBe(BIG);
        expect(list.factors[0].metadata).toEqual({ user_id: '5' });
    });

    it('adds and rotates a factor for a user ID above 2^53 with the exact digits', async () => {
        const raw = `{"factor":{"id":"f-9","user_id":${BIG},"type":"totp","credential":"AQID","registered_at":"2026-11-01T10:00:00Z"},"factor_set_version":3}`;
        const { client, calls } = await connected((c) =>
            c.url.endsWith('/rotate')
                ? { raw: `{"new_factor":{"id":"f-10","user_id":${BIG},"type":"totp","credential":"BAUG","registered_at":"2026-11-01T10:00:00Z"}}` }
                : { raw, status: 201 },
        );
        const r = await client.userFactors.add({ userId: BIG, type: 'totp', credential: 'AQID', metadata: { user_id: '5' } });
        expect(calls[0].body).toBe(`{"user_id":${BIG},"type":"totp","credential":"AQID","metadata":{"user_id":"5"}}`);
        expect(r.factor.userId).toBe(BIG);
        const f = await client.userFactors.rotate('f-9', { userId: BIG, type: 'totp', credential: 'BAUG' });
        expect(calls[1].body).toBe(`{"old_factor_id":"f-9","new_factor":{"user_id":${BIG},"type":"totp","credential":"BAUG"}}`);
        expect(f.userId).toBe(BIG);
    });

    it('refuses a user ID that is not a decimal number before any request', async () => {
        const { client, calls } = await connected(() => ({ body: {} }));
        await expect(client.userFactors.add({ userId: '1e3', type: 'totp', credential: 'AQID' })).rejects.toThrow(/user ID/);
        await expect(client.userFactors.list('-1')).rejects.toThrow(/user ID/);
        expect(calls).toHaveLength(0);
    });

    it('surfaces a refusal as an error', async () => {
        const { client } = await connected(() => ({ body: { error: 'factor not found' }, status: 404 }));
        await expect(client.userFactors.get('x')).rejects.toThrow(/not found/);
    });
});

describe('certs delegation policies (REST)', () => {
    const WIRE = { tenantID: 'acme', principal: 'svc-quicbaas', scope: ['users:read'], ttl: '1h0m0s' };
    const POLICY = { tenantId: 'acme', principal: 'svc-quicbaas', scope: ['users:read'], ttl: '1h0m0s' };

    it('lists the caller tenant policies', async () => {
        const { client, calls } = await connected(() => ({ body: { policies: [WIRE] } }));
        const list = await client.certs.listDelegationPolicies();
        expect(calls[0].method).toBe('GET');
        expect(new URL(calls[0].url).pathname).toBe('/certs/delegate/policies');
        expect(list).toEqual([POLICY]);
    });

    it('puts a policy with a POST', async () => {
        const { client, calls } = await connected(() => ({ body: WIRE, status: 201 }));
        const p = await client.certs.putDelegationPolicy({ principal: 'svc-quicbaas', scope: ['users:read'], ttl: '1h' });
        expect(calls[0].method).toBe('POST');
        expect(new URL(calls[0].url).pathname).toBe('/certs/delegate/policies');
        expect(JSON.parse(calls[0].body)).toEqual({ principal: 'svc-quicbaas', scope: ['users:read'], ttl: '1h' });
        expect(p).toEqual(POLICY);
    });

    it('deletes the escaped principal', async () => {
        const { client, calls } = await connected(() => ({ status: 204 }));
        await client.certs.deleteDelegationPolicy('svc/a');
        expect(calls[0].method).toBe('DELETE');
        expect(new URL(calls[0].url).pathname).toBe('/certs/delegate/policies/svc%2Fa');
    });
});

describe('userFactors and delegation policies (Wails)', () => {
    it('are REST only and throw NotImplementedError', async () => {
        vi.stubGlobal('window', { go: { main: { CertBinding: {} } } });
        const client = new WailsClient();
        await expect(client.userFactors.list(1)).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.userFactors.get('x')).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.userFactors.add({ userId: 1, type: 'mtls', credential: '' })).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.userFactors.setLabel('x', 'y')).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.userFactors.revoke('x')).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.userFactors.delete('x')).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.userFactors.rotate('x', { userId: 1, type: 'mtls', credential: '' })).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.certs.listDelegationPolicies()).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.certs.putDelegationPolicy({ principal: 'p', scope: [] })).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.certs.deleteDelegationPolicy('p')).rejects.toBeInstanceOf(NotImplementedError);
    });
});
