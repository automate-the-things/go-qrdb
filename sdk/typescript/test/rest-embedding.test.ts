/**
 * REST wire contract of EmbeddingClient (row 1884).
 *
 * The routes are pkg/api/rest/handlers_embedding.go: POST /v1/embeddings,
 * POST /v1/embeddings/batch and GET /v1/embedding/models?provider=. The
 * service is node-wide, so no call carries the X-QRDB-Database header, and a
 * refusal surfaces as a TransportError with the HTTP status.
 */

import { describe, it, expect, vi, beforeEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import { TransportError } from '../src/errors.js';

interface CapturedRequest {
    url: string;
    method: string;
    body: unknown;
    headers: Record<string, string>;
}

const BASE = 'https://localhost:63002';

function installMockFetch(responseBody: unknown = {}, status = 200): CapturedRequest[] {
    const calls: CapturedRequest[] = [];
    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
        const url = typeof input === 'string' ? input : (input as URL).toString();
        const body = init?.body && typeof init.body === 'string' ? JSON.parse(init.body) : undefined;
        const headers: Record<string, string> = {};
        if (init?.headers && typeof init.headers === 'object') {
            for (const [k, v] of Object.entries(init.headers as Record<string, string>)) {
                headers[k.toLowerCase()] = v;
            }
        }
        calls.push({ url, method: init?.method ?? 'GET', body, headers });
        return new Response(JSON.stringify(responseBody), {
            status,
            headers: { 'Content-Type': 'application/json' },
        });
    });
    return calls;
}

async function connectedClient(): Promise<RestClient> {
    installMockFetch({ status: 'ok' });
    const client = new RestClient(BASE);
    await client.connection.connect(BASE);
    return client;
}

describe('EmbeddingClient — REST wire contract', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('embed POSTs /v1/embeddings and returns positional number[][] vectors', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            embeddings: [
                [0.25, -0.5, 1],
                [0, 0.125, -1],
            ],
            model: 'text-embedding-3-small',
            cached: false,
            usage: { prompt_tokens: 4, total_tokens: 4 },
        });
        const res = await client.embedding.embed({
            texts: ['alpha', 'beta'],
            model: 'text-embedding-3-small',
            provider: 'openai',
        });
        expect(calls[0].method).toBe('POST');
        expect(calls[0].url).toBe(`${BASE}/v1/embeddings`);
        expect(calls[0].body).toEqual({ texts: ['alpha', 'beta'], model: 'text-embedding-3-small', provider: 'openai' });
        expect(calls[0].headers['x-qrdb-database']).toBeUndefined();
        expect(res).toEqual({
            embeddings: [
                [0.25, -0.5, 1],
                [0, 0.125, -1],
            ],
            model: 'text-embedding-3-small',
            cached: false,
            usage: { promptTokens: 4, totalTokens: 4 },
        });
        for (const v of res.embeddings) {
            expect(Array.isArray(v)).toBe(true);
            for (const x of v) {
                expect(typeof x).toBe('number');
            }
        }
    });

    it('embed reports cached as the server returns it', async () => {
        const client = await connectedClient();
        installMockFetch({ embeddings: [[1]], model: 'm', cached: true });
        const res = await client.embedding.embed({ texts: ['a'] });
        expect(res.cached).toBe(true);
        expect(res.usage).toBeUndefined();
    });

    it('batchEmbed POSTs /v1/embeddings/batch with a snake_case batch_size', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            embeddings: [[1, 2], [3, 4], [5, 6]],
            model: 'm',
            usage: { prompt_tokens: 6, total_tokens: 6 },
        });
        const res = await client.embedding.batchEmbed({ texts: ['a', 'b', 'c'], batchSize: 2 });
        expect(calls[0].method).toBe('POST');
        expect(calls[0].url).toBe(`${BASE}/v1/embeddings/batch`);
        expect(calls[0].body).toEqual({ texts: ['a', 'b', 'c'], batch_size: 2 });
        expect(calls[0].headers['x-qrdb-database']).toBeUndefined();
        expect(res.embeddings).toEqual([[1, 2], [3, 4], [5, 6]]);
        expect(res.usage).toEqual({ promptTokens: 6, totalTokens: 6 });
    });

    it('listModels GETs /v1/embedding/models with no query for the default provider', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            models: [{ name: 'small', dimensions: 1536, max_tokens: 8191 }, { name: 'bare' }],
        });
        const res = await client.embedding.listModels();
        expect(calls[0].method).toBe('GET');
        expect(calls[0].url).toBe(`${BASE}/v1/embedding/models`);
        expect(calls[0].headers['x-qrdb-database']).toBeUndefined();
        expect(res.models).toEqual([{ name: 'small', dimensions: 1536, maxTokens: 8191 }, { name: 'bare' }]);
    });

    it('listModels sends the provider query when one is named', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ models: [] });
        await client.embedding.listModels('my provider');
        expect(calls[0].url).toBe(`${BASE}/v1/embedding/models?provider=my%20provider`);
    });

    it.each([
        [404, 'not found'],
        [400, 'texts must not be empty'],
        [403, 'permission denied: embedding:embed'],
        [503, 'embedding provider unavailable'],
    ])('a %d refusal surfaces as a TransportError with its status', async (status, message) => {
        const client = await connectedClient();
        installMockFetch({ error: message }, status);
        const err = await client.embedding.embed({ texts: ['a'] }).catch((e: unknown) => e);
        expect(err).toBeInstanceOf(TransportError);
        expect((err as TransportError).statusCode).toBe(status);
        expect((err as TransportError).message).toContain(message);
    });

    it('rejects before any request when not connected', async () => {
        const calls = installMockFetch({});
        const client = new RestClient(BASE);
        await expect(client.embedding.listModels()).rejects.toThrow();
        expect(calls).toHaveLength(0);
    });
});
