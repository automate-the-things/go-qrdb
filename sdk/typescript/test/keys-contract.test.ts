/**
 * Copyright 2026 Jeremy Hahn
 * SPDX-License-Identifier: Apache-2.0
 *
 * REST wire contract of the key-management calls the web UI's keys pages
 * use: the tenant data-encryption keyring (/v1/dek), the credential
 * rotation policy and the system barrier's recovery key. The desktop client
 * has no Go binding for them and refuses each with NotImplementedError.
 */

import { describe, it, expect, vi, beforeEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import { WailsClient } from '../src/wails.js';
import { NotImplementedError } from '../src/errors.js';

interface CapturedRequest {
    url: string;
    method: string;
    body: unknown;
    headers: Headers;
    redirect: RequestRedirect | undefined;
}

function installMockFetch(responseBody: unknown = {}, status = 200): CapturedRequest[] {
    const calls: CapturedRequest[] = [];
    vi.stubGlobal(
        'fetch',
        async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
            const url = typeof input === 'string' ? input : (input as URL).toString();
            const method = init?.method ?? 'GET';
            let body: unknown = undefined;
            if (init?.body && typeof init.body === 'string') {
                body = JSON.parse(init.body);
            }
            calls.push({ url, method, body, headers: new Headers(init?.headers), redirect: init?.redirect });
            if (status === 204) {
                return new Response(null, { status: 204 });
            }
            return new Response(JSON.stringify(responseBody), {
                status,
                headers: { 'Content-Type': 'application/json' },
            });
        },
    );
    return calls;
}

async function connectedClient(): Promise<RestClient> {
    installMockFetch({ status: 'ok' });
    const client = new RestClient('https://localhost:63002');
    await client.connection.connect('https://localhost:63002');
    return client;
}

const BASE = 'https://localhost:63002';

const KEYRING = {
    tenant_id: 'acme',
    algorithm: 'AES-256-GCM',
    current_version: 2,
    versions: [
        { version: 1, created_at: '2026-11-01T00:00:00Z', retired_at: '2026-11-20T00:00:00Z' },
        { version: 2, created_at: '2026-11-20T00:00:00Z', provider_id: 'barrier', key_ref: 'tenant/acme/dek' },
    ],
};

beforeEach(() => {
    vi.unstubAllGlobals();
});

describe('TenantClient keyring — REST wire contract', () => {
    it('dekStatus GETs /v1/dek/status and decodes the keyring', async () => {
        const client = await connectedClient();
        const calls = installMockFetch(KEYRING);

        const status = await client.tenants.dekStatus();

        expect(calls[0]!.method).toBe('GET');
        expect(calls[0]!.url).toBe(`${BASE}/v1/dek/status`);
        expect(status.tenantId).toBe('acme');
        expect(status.currentVersion).toBe(2);
        expect(status.versions[0]!.retiredAt).toBe('2026-11-20T00:00:00Z');
        expect(status.versions[1]!.providerId).toBe('barrier');
        expect(status.versions[1]!.keyRef).toBe('tenant/acme/dek');
    });

    it('dekStatus names another tenant in the query and defaults versions to []', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ tenant_id: 'a b', algorithm: 'AES-256-GCM', current_version: 0 });

        const status = await client.tenants.dekStatus('a b');

        expect(calls[0]!.url).toBe(`${BASE}/v1/dek/status?tenant_id=a%20b`);
        expect(status.versions).toEqual([]);
    });

    it('dekRotate POSTs /v1/dek/rotate with the tenant', async () => {
        const client = await connectedClient();
        const calls = installMockFetch(KEYRING);

        const status = await client.tenants.dekRotate('acme');

        expect(calls[0]!.method).toBe('POST');
        expect(calls[0]!.url).toBe(`${BASE}/v1/dek/rotate`);
        expect(calls[0]!.body).toEqual({ tenant_id: 'acme' });
        expect(status.currentVersion).toBe(2);
    });

    it('dekRetire POSTs /v1/dek/retire with the version', async () => {
        const client = await connectedClient();
        const calls = installMockFetch(KEYRING);

        await client.tenants.dekRetire(1);

        expect(calls[0]!.method).toBe('POST');
        expect(calls[0]!.url).toBe(`${BASE}/v1/dek/retire`);
        expect(calls[0]!.body).toEqual({ version: 1 });
    });

    it('dekRewrap POSTs /v1/dek/rewrap and passes the base64 through', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ ciphertext: 'bmV3', from_version: 1, to_version: 2 });

        const out = await client.tenants.dekRewrap({ tenantId: 'acme', ciphertext: 'b2xk', aad: 'YWFk' });

        expect(calls[0]!.url).toBe(`${BASE}/v1/dek/rewrap`);
        expect(calls[0]!.body).toEqual({ tenant_id: 'acme', ciphertext: 'b2xk', aad: 'YWFk' });
        expect(out).toEqual({ ciphertext: 'bmV3', fromVersion: 1, toVersion: 2 });
    });
});

describe('CredentialClient rotation policy — REST wire contract', () => {
    it('rotationPolicy GETs /v1/credentials/{name}/rotation-policy', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            name: 'db password',
            enabled: true,
            interval: '720h0m0s',
            retain_versions: 3,
            next_rotation: '2026-12-29T00:00:00Z',
        });

        const policy = await client.credentials.rotationPolicy('db password');

        expect(calls[0]!.method).toBe('GET');
        expect(calls[0]!.url).toBe(`${BASE}/v1/credentials/db%20password/rotation-policy?name_encoding=escaped`);
        expect(policy).toEqual({
            name: 'db password',
            enabled: true,
            interval: '720h0m0s',
            retainVersions: 3,
            nextRotation: '2026-12-29T00:00:00Z',
        });
    });

    it('setRotationPolicy PUTs the snake_case policy', async () => {
        const client = await connectedClient();
        const calls = installMockFetch(null, 204);

        await client.credentials.setRotationPolicy({ name: 'db-password', enabled: false, interval: '24h', retainVersions: 1 });

        expect(calls[0]!.method).toBe('PUT');
        expect(calls[0]!.url).toBe(`${BASE}/v1/credentials/db-password/rotation-policy?name_encoding=escaped`);
        expect(calls[0]!.body).toEqual({ name: 'db-password', enabled: false, interval: '24h', retain_versions: 1 });
    });

    it.each([
        ['db/main', 'db%252Fmain'],
        ['a%b', 'a%2525b'],
    ])('rotationPolicy sends %s in the escaped name encoding', async (name, segment) => {
        const client = await connectedClient();
        const calls = installMockFetch({ name, enabled: false, interval: '', retain_versions: 0 });

        await client.credentials.rotationPolicy(name);

        expect(calls[0]!.url).toBe(`${BASE}/v1/credentials/${segment}/rotation-policy?name_encoding=escaped`);
    });

    it.each([
        ['db/main', 'db%252Fmain'],
        ['a%b', 'a%2525b'],
    ])('setRotationPolicy sends %s in the escaped name encoding', async (name, segment) => {
        const client = await connectedClient();
        const calls = installMockFetch(null, 204);

        await client.credentials.setRotationPolicy({ name, enabled: true, interval: '24h', retainVersions: 2 });

        expect(calls[0]!.url).toBe(`${BASE}/v1/credentials/${segment}/rotation-policy?name_encoding=escaped`);
        expect(calls[0]!.body).toEqual({ name, enabled: true, interval: '24h', retain_versions: 2 });
    });
});

describe('SealClient recovery key — REST wire contract', () => {
    it('generateRecoveryKeys POSTs /v1/barrier/recovery/generate', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ threshold: 2, total: 3, share_count: 3 });

        const out = await client.seal.generateRecoveryKeys({ threshold: 2, soPin: '1234' });

        expect(calls[0]!.method).toBe('POST');
        expect(calls[0]!.url).toBe(`${BASE}/v1/barrier/recovery/generate`);
        expect(calls[0]!.body).toEqual({ threshold: 2, so_pin: '1234' });
        expect(calls[0]!.headers.get('X-QRDB-SO-PIN')).toBe('1234');
        expect(calls[0]!.redirect).toBe('error');
        expect(out).toEqual({ threshold: 2, total: 3, shareCount: 3 });
    });

    it('generateRecoveryKeys without a PIN sends no PIN header and no so_pin', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ threshold: 1, total: 1, share_count: 1 });

        await client.seal.generateRecoveryKeys({ threshold: 1 });

        expect(calls[0]!.body).toEqual({ threshold: 1 });
        expect(calls[0]!.headers.has('X-QRDB-SO-PIN')).toBe(false);
    });

    it('deleteRecoveryKeys with a PIN sends X-QRDB-SO-PIN on the secret path', async () => {
        const client = await connectedClient();
        const calls = installMockFetch(null, 204);

        await client.seal.deleteRecoveryKeys('1234');

        expect(calls[0]!.method).toBe('DELETE');
        expect(calls[0]!.url).toBe(`${BASE}/v1/barrier/recovery`);
        expect(calls[0]!.headers.get('X-QRDB-SO-PIN')).toBe('1234');
        expect(calls[0]!.redirect).toBe('error');
    });

    it('deleteRecoveryKeys DELETEs /v1/barrier/recovery', async () => {
        const client = await connectedClient();
        const calls = installMockFetch(null, 204);

        await client.seal.deleteRecoveryKeys();

        expect(calls[0]!.method).toBe('DELETE');
        expect(calls[0]!.url).toBe(`${BASE}/v1/barrier/recovery`);
        expect(calls[0]!.headers.has('X-QRDB-SO-PIN')).toBe(false);
    });

    it('hasRecoveryKeys GETs /v1/barrier/recovery/status', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ has_keys: true });

        expect(await client.seal.hasRecoveryKeys()).toBe(true);
        expect(calls[0]!.method).toBe('GET');
        expect(calls[0]!.url).toBe(`${BASE}/v1/barrier/recovery/status`);
    });
});

describe('WailsClient key calls without a Go binding', () => {
    it('refuses each with NotImplementedError', async () => {
        // Each getter reads window.go; no binding below answers these calls.
        vi.stubGlobal('window', { go: { main: { SealBinding: {}, TenantBinding: {}, CredentialBinding: {} } } });
        const client = new WailsClient();
        await expect(client.tenants.dekStatus()).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.tenants.dekRotate()).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.tenants.dekRetire(1)).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.tenants.dekRewrap({ ciphertext: '' })).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.credentials.rotationPolicy('x')).rejects.toBeInstanceOf(NotImplementedError);
        await expect(
            client.credentials.setRotationPolicy({ name: 'x', enabled: true, interval: '1h', retainVersions: 1 }),
        ).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.seal.generateRecoveryKeys({ threshold: 1 })).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.seal.deleteRecoveryKeys()).rejects.toBeInstanceOf(NotImplementedError);
        await expect(client.seal.hasRecoveryKeys()).rejects.toBeInstanceOf(NotImplementedError);
    });
});
