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
 * Wire contract for database.seal and database.unseal on both transports:
 * REST POSTs /v1/databases/{name}/seal and /v1/databases/{name}/unseal
 * (body `{"secret": ...}`, 204 No Content), the desktop calls
 * DatabaseBinding.Seal(name) and DatabaseBinding.Unseal(name, secret).
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

interface Call { method: string; path: string; body?: string }

function stubFetch(status = 204, body?: unknown): Call[] {
    const calls: Call[] = [];
    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
        const url = typeof input === 'string' ? input : (input as URL).toString();
        calls.push({ method: init?.method ?? 'GET', path: new URL(url).pathname, body: init?.body as string | undefined });
        if (status === 204) {
            return new Response(null, { status });
        }
        return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
    });
    return calls;
}

async function restClient(): Promise<RestClient> {
    const client = new RestClient('https://db.example.com:8443');
    vi.stubGlobal('fetch', async (): Promise<Response> =>
        new Response(JSON.stringify({ status: 'ok' }), { status: 200, headers: { 'Content-Type': 'application/json' } }));
    await client.connection.connect('https://db.example.com:8443');
    return client;
}

describe('RestClient database.seal', () => {
    beforeEach(() => vi.unstubAllGlobals());
    afterEach(() => vi.unstubAllGlobals());

    it('POSTs the seal route with no body', async () => {
        const client = await restClient();
        const calls = stubFetch();

        await expect(client.database.seal('vault')).resolves.toBeUndefined();

        expect(calls.map((c) => `${c.method} ${c.path}`)).toEqual(['POST /v1/databases/vault/seal']);
        expect(calls[0].body).toBeUndefined();
    });

    it('path-escapes the database name', async () => {
        const client = await restClient();
        const calls = stubFetch();

        await client.database.seal('a/b');

        expect(calls[0].path).toBe('/v1/databases/a%2Fb/seal');
    });

    it('reports the server refusal', async () => {
        const client = await restClient();
        stubFetch(404, { error: 'database "vault" not found' });

        await expect(client.database.seal('vault')).rejects.toThrow(/not found/);
    });
});

describe('RestClient database.unseal', () => {
    beforeEach(() => vi.unstubAllGlobals());
    afterEach(() => vi.unstubAllGlobals());

    it('POSTs the secret to the unseal route', async () => {
        const client = await restClient();
        const calls = stubFetch();

        await expect(client.database.unseal('vault', 'correct horse')).resolves.toBeUndefined();

        expect(calls.map((c) => `${c.method} ${c.path}`)).toEqual(['POST /v1/databases/vault/unseal']);
        expect(JSON.parse(calls[0].body ?? '')).toEqual({ secret: 'correct horse' });
    });

    it('sends an empty secret for a strategy that takes none', async () => {
        const client = await restClient();
        const calls = stubFetch();

        await client.database.unseal('vault', '');

        expect(JSON.parse(calls[0].body ?? '')).toEqual({ secret: '' });
    });

    it('reports the server refusal', async () => {
        const client = await restClient();
        stubFetch(401, { error: 'wrong passphrase' });

        await expect(client.database.unseal('vault', 'nope')).rejects.toThrow(/wrong passphrase/);
    });
});

describe('WailsClient database.seal and database.unseal', () => {
    beforeEach(() => vi.unstubAllGlobals());
    afterEach(() => vi.unstubAllGlobals());

    function installBinding(): { seal: ReturnType<typeof vi.fn<BindingFn>>; unseal: ReturnType<typeof vi.fn<BindingFn>> } {
        const seal = vi.fn<BindingFn>(async () => null);
        const unseal = vi.fn<BindingFn>(async () => null);
        vi.stubGlobal('window', { go: { main: { DatabaseBinding: { Seal: seal, Unseal: unseal } } } });
        return { seal, unseal };
    }

    it('calls DatabaseBinding.Seal with the database', async () => {
        const { seal } = installBinding();

        await expect(new WailsClient().database.seal('vault')).resolves.toBeUndefined();

        expect(seal).toHaveBeenCalledWith('vault');
    });

    it('calls DatabaseBinding.Unseal with the database and the secret', async () => {
        const { unseal } = installBinding();

        await expect(new WailsClient().database.unseal('vault', 'correct horse')).resolves.toBeUndefined();

        expect(unseal).toHaveBeenCalledWith('vault', 'correct horse');
    });

    it('reports the binding refusal', async () => {
        vi.stubGlobal('window', { go: { main: { DatabaseBinding: {
            Seal: vi.fn<BindingFn>(async () => { throw new Error('database "vault" not found'); }),
            Unseal: vi.fn<BindingFn>(async () => { throw new Error('wrong passphrase'); }),
        } } } });

        await expect(new WailsClient().database.seal('vault')).rejects.toThrow('not found');
        await expect(new WailsClient().database.unseal('vault', 'x')).rejects.toThrow('wrong passphrase');
    });
});
