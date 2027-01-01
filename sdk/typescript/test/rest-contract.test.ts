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
 * REST contract tests: verify that the SDK sends exactly the URLs and JSON
 * bodies that the Go REST handlers expect.  Each test installs a mock fetch,
 * exercises one SDK method, then asserts on the captured request.
 */

import { describe, it, expect, vi, beforeEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import type { TenantQuotas } from '../src/types.js';
import { CertExportError, ConnectionChangedError, UnsupportedOptionError } from '../src/errors.js';

// ---------------------------------------------------------------------------
// Fetch mock helpers
// ---------------------------------------------------------------------------

/** Recorded details of a single fetch call. */
interface CapturedRequest {
    url: string;
    method: string;
    body: unknown;
    headers: Record<string, string>;
}

/**
 * Installs a global mock fetch that records every call and responds with the
 * provided JSON body (status 200). Returns an array that accumulates records.
 */
function installMockFetch(responseBody: unknown = {}): CapturedRequest[] {
    const calls: CapturedRequest[] = [];

    vi.stubGlobal(
        'fetch',
        async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
            const url = typeof input === 'string' ? input : (input as URL).toString();
            const method = init?.method ?? 'GET';
            let body: unknown = undefined;
            if (init?.body && typeof init.body === 'string') {
                try {
                    body = JSON.parse(init.body);
                } catch {
                    body = init.body;
                }
            }
            const headers: Record<string, string> = {};
            if (init?.headers && typeof init.headers === 'object') {
                for (const [k, v] of Object.entries(init.headers as Record<string, string>)) {
                    headers[k.toLowerCase()] = v;
                }
            }
            calls.push({ url, method, body, headers });

            return new Response(JSON.stringify(responseBody), {
                status: 200,
                headers: { 'Content-Type': 'application/json' },
            });
        },
    );

    return calls;
}

/**
 * Creates a RestClient already in the "connected" state using a mock fetch
 * that accepts all requests.  The mock is consumed by the connect handshake;
 * callers should install a fresh mock before exercising the method under test.
 */
async function connectedClient(): Promise<RestClient> {
    installMockFetch({ status: 'ok' });
    const client = new RestClient('https://localhost:63002');
    await client.connection.connect('https://localhost:63002');
    return client;
}

describe('tenants.barrierInit pins its origin across a reconnect', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    for (const strategy of ['passphrase', 'shamir'] as const) {
        it(`${strategy}: a connect to B while init/begin on A is in flight sends nothing to B`, async () => {
            const serverA = 'https://a.example:63002';
            const serverB = 'https://b.example:63002';
            const calls: { url: string; body?: string }[] = [];
            let releaseBegin!: () => void;
            const beginHeld = new Promise<void>((resolve) => { releaseBegin = resolve; });
            let beginStarted!: () => void;
            const beginSeen = new Promise<void>((resolve) => { beginStarted = resolve; });
            vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
                const url = typeof input === 'string' ? input : (input as URL).toString();
                calls.push({ url, body: typeof init?.body === 'string' ? init.body : undefined });
                if (url === `${serverA}/v1/tenants/t1/barrier/init/begin`) {
                    beginStarted();
                    await beginHeld;
                }
                return new Response(JSON.stringify({ status: 'ok' }), {
                    status: 200,
                    headers: { 'Content-Type': 'application/json' },
                });
            });
            const client = new RestClient(serverA);
            await client.connection.connect(serverA);

            const init = client.tenants.barrierInit({
                tenantId: 't1', strategy, passphrase: 'correct horse', threshold: 2, shares: 3,
            });
            await beginSeen;
            await client.connection.connect(serverB);
            releaseBegin();

            await expect(init).rejects.toBeInstanceOf(ConnectionChangedError);
            const toB = calls.filter((c) => c.url.startsWith(serverB));
            expect(toB.map((c) => c.url)).toEqual([`${serverB}/health`, `${serverB}/status`]);
            expect(toB.some((c) => c.body?.includes('passphrase'))).toBe(false);
            // Nothing but the held begin went to A after the connect either.
            expect(calls.filter((c) => c.url.includes('/barrier/init/complete'))).toHaveLength(0);
        });
    }
});

describe('database.create refuses options REST cannot serve', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('mode remote is refused and nothing is sent', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});
        await expect(client.database.create({ name: 'r1', backend: 'memory', mode: 'remote' }))
            .rejects.toBeInstanceOf(UnsupportedOptionError);
        expect(calls).toHaveLength(0);
    });

    it('a connection is refused and nothing is sent', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});
        await expect(client.database.create({
            name: 'r2', backend: 'memory', connection: { transport: 'rest', address: 'https://b.example' },
        })).rejects.toBeInstanceOf(UnsupportedOptionError);
        expect(calls).toHaveLength(0);
    });

    it('mode embedded sends the wire body without a mode field', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ name: 'e1' });
        await client.database.create({ name: 'e1', backend: 'memory', mode: 'embedded' });
        expect(calls).toHaveLength(1);
        const body = calls[0].body as Record<string, unknown>;
        expect(body['name']).toBe('e1');
        expect(body['mode']).toBeUndefined();
    });
});

// ---------------------------------------------------------------------------
// Bug 1: Transaction target/result/type must be strings, and field names must
//        be snake_case: success_ops, failure_ops, create_revision, mod_revision,
//        range_end, lease_id.
// ---------------------------------------------------------------------------

describe('batch wire format', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('maps OpType numbers to server string names and snake_case fields', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ responses: [] });

        await client.batch.execute([
            { type: 0, key: 'a', value: 'v' },
            { type: 1, key: 'b' },
            { type: 2, key: 'c' },
            { type: 3, key: 'd', rangeEnd: 'e' },
        ]);

        expect(calls).toHaveLength(1);
        const req = calls[0];
        expect(req.url).toBe('https://localhost:63002/batch');
        expect(req.method).toBe('POST');
        const body = req.body as { ops: Array<Record<string, unknown>> };
        expect(body.ops.map((o) => o['type'])).toEqual(['put', 'get', 'delete', 'range']);
        expect(body.ops[3]['range_end']).toBe('e');
        expect(body.ops[3]).not.toHaveProperty('rangeEnd');
    });
});

describe('Bug 1 – transaction wire format', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('maps CompareTarget numbers to server string names', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ succeeded: true, revision: 1, responses: [] });

        await client.transaction.execute({
            compares: [
                { key: 'k', target: 0, result: 0 }, // version / equal
                { key: 'k', target: 1, result: 1 }, // create_revision / greater
                { key: 'k', target: 2, result: 2 }, // mod_revision / less
                { key: 'k', target: 3, result: 3, value: 'v' }, // value / not_equal
            ],
            successOps: [],
            failureOps: [],
        });

        expect(calls).toHaveLength(1);
        const req = calls[0];
        expect(req.url).toBe('https://localhost:63002/tx');
        expect(req.method).toBe('POST');

        const body = req.body as {
            compares: Array<{ target: string; result: string }>;
            success_ops: unknown[];
            failure_ops: unknown[];
        };

        expect(body.compares[0].target).toBe('version');
        expect(body.compares[0].result).toBe('equal');
        expect(body.compares[1].target).toBe('create_revision');
        expect(body.compares[1].result).toBe('greater');
        expect(body.compares[2].target).toBe('mod_revision');
        expect(body.compares[2].result).toBe('less');
        expect(body.compares[3].target).toBe('value');
        expect(body.compares[3].result).toBe('not_equal');
    });

    it('maps OpType numbers to server string names and uses snake_case field names', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ succeeded: true, revision: 1, responses: [] });

        await client.transaction.execute({
            compares: [],
            successOps: [
                { type: 0, key: 'a', value: 'v', leaseId: 42 }, // put
                { type: 1, key: 'b' },                            // get
                { type: 2, key: 'c' },                            // delete
                { type: 3, key: 'd', rangeEnd: 'z' },             // range
            ],
            failureOps: [{ type: 0, key: 'fb', value: 'fv' }],
        });

        expect(calls).toHaveLength(1);
        const body = calls[0].body as {
            success_ops: Array<{
                type: string;
                key: string;
                value?: string;
                range_end?: string;
                lease_id?: number;
            }>;
            failure_ops: Array<{ type: string; key: string; value?: string }>;
        };

        // Top-level field names must be snake_case.
        expect(Object.keys(body)).toContain('success_ops');
        expect(Object.keys(body)).toContain('failure_ops');
        expect(Object.keys(body)).not.toContain('successOps');
        expect(Object.keys(body)).not.toContain('failureOps');

        expect(body.success_ops[0].type).toBe('put');
        expect(body.success_ops[0].lease_id).toBe(42);
        expect(body.success_ops[1].type).toBe('get');
        expect(body.success_ops[2].type).toBe('delete');
        expect(body.success_ops[3].type).toBe('range');
        expect(body.success_ops[3].range_end).toBe('z');

        expect(body.failure_ops[0].type).toBe('put');
    });

    it('serializes compare camelCase fields to snake_case wire names', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ succeeded: false, revision: 0, responses: [] });

        await client.transaction.execute({
            compares: [{
                key: 'k',
                target: 1,
                result: 0,
                createRevision: 5,
                modRevision: 10,
            }],
            successOps: [],
            failureOps: [],
        });

        expect(calls).toHaveLength(1);
        const compare = (calls[0].body as { compares: Array<Record<string, unknown>> }).compares[0];
        expect(compare['create_revision']).toBe(5);
        expect(compare['mod_revision']).toBe(10);
        expect(compare['createRevision']).toBeUndefined();
        expect(compare['modRevision']).toBeUndefined();
    });
});

// ---------------------------------------------------------------------------
// Bug 2: watchPrefix must send key=<prefix>&prefix=true, not prefix=<prefix>.
// ---------------------------------------------------------------------------

describe('Bug 2 – watchPrefix query parameters', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('sends key=<prefix>&prefix=true for watchPrefix', async () => {
        const client = await connectedClient();

        let capturedUrl = '';
        vi.stubGlobal(
            'fetch',
            async (input: RequestInfo | URL): Promise<Response> => {
                capturedUrl = typeof input === 'string' ? input : (input as URL).toString();
                // Minimal SSE response that ends the stream immediately.
                return new Response(null, {
                    status: 200,
                    headers: { 'Content-Type': 'text/event-stream' },
                });
            },
        );

        const handle = await client.watch.watchPrefix('test-', {});
        await handle.cancel();

        const url = new URL(capturedUrl);
        expect(url.pathname).toBe('/watch');
        expect(url.searchParams.get('key')).toBe('test-');
        expect(url.searchParams.get('prefix')).toBe('true');
        // Must NOT use the prefix value as the parameter name.
        expect(url.searchParams.get('test-')).toBeNull();
    });

    it('exact-key watch does not set prefix=true', async () => {
        const client = await connectedClient();

        let capturedUrl = '';
        vi.stubGlobal(
            'fetch',
            async (input: RequestInfo | URL): Promise<Response> => {
                capturedUrl = typeof input === 'string' ? input : (input as URL).toString();
                return new Response(null, {
                    status: 200,
                    headers: { 'Content-Type': 'text/event-stream' },
                });
            },
        );

        const handle = await client.watch.watch('exact-key', {});
        await handle.cancel();

        const url = new URL(capturedUrl);
        expect(url.searchParams.get('key')).toBe('exact-key');
        expect(url.searchParams.get('prefix')).toBeNull();
    });
});

// ---------------------------------------------------------------------------
// Bug 3: Index query and scan use index_name (snake_case), not indexName: the
// query in its parameters, the scan in its body.
// ---------------------------------------------------------------------------

describe('Bug 3 – index query parameter naming', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('query sends index_name=<val>&value=<val>', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ keys: [] });

        await client.index.query('my-index', 'search-value');

        expect(calls).toHaveLength(1);
        const url = new URL(calls[0].url);
        expect(url.pathname).toBe('/index/query');
        expect(url.searchParams.get('index_name')).toBe('my-index');
        expect(url.searchParams.get('value')).toBe('search-value');
        expect(url.searchParams.get('indexName')).toBeNull();
    });

    it('scan posts index_name, start and end in the body', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ entries: {} });

        await client.index.scan('my-index', 'aaa', 'zzz');

        expect(calls).toHaveLength(1);
        const url = new URL(calls[0].url);
        expect(url.pathname).toBe('/index/scan');
        expect(url.search).toBe('');
        expect(calls[0].method).toBe('POST');
        expect(calls[0].headers['content-type']).toBe('application/json');
        expect(calls[0].body).toEqual({ index_name: 'my-index', start: 'aaa', end: 'zzz' });
    });

    it.each([
        ['start', '', 'zzz', { index_name: 'my-index', end: 'zzz' }],
        ['end', 'aaa', '', { index_name: 'my-index', start: 'aaa' }],
        ['start and end', '', '', { index_name: 'my-index' }],
    ])('scan leaves an empty %s out of the body: an open bound', async (_name, start, end, body) => {
        const client = await connectedClient();
        const calls = installMockFetch({ entries: {} });

        await client.index.scan('my-index', start, end);

        expect(calls[0].body).toEqual(body);
    });
});

// ---------------------------------------------------------------------------
// Answers keyed by user data (indexed values, KV keys, SQL column names) keep
// their keys as the server sent them: the snake_case to camelCase conversion
// would rename them, and merge two that differ only by it (#2944).
// ---------------------------------------------------------------------------

describe('Inbound — answers keyed by user data keep their keys', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('index.scan returns each indexed value as sent', async () => {
        const client = await connectedClient();
        installMockFetch({ entries: { a_b: ['k1'], _x: ['k2'], a__b: ['k3'], cD: ['k4'] } });

        const result = await client.index.scan('my-index', '', '');

        expect(result.entries).toEqual([
            { value: 'a_b', keys: ['k1'] },
            { value: '_x', keys: ['k2'] },
            { value: 'a__b', keys: ['k3'] },
            { value: 'cD', keys: ['k4'] },
        ]);
    });

    it('index.scan keeps a_b and aB as two entries, each with its own keys', async () => {
        const client = await connectedClient();
        installMockFetch({ entries: { a_b: ['k1', 'k2'], aB: ['k3'] } });

        const result = await client.index.scan('my-index', '', '');

        expect(result.entries).toEqual([
            { value: 'a_b', keys: ['k1', 'k2'] },
            { value: 'aB', keys: ['k3'] },
        ]);
    });

    it('kv.scan returns each key as sent, a_b and aB as two pairs', async () => {
        const client = await connectedClient();
        // "MQ==", "Mg==" and "Mw==" are base64("1"), base64("2") and base64("3").
        installMockFetch({ pairs: { a_b: 'MQ==', aB: 'Mg==', _x: 'Mw==' } });

        const result = await client.kv.scan('');

        expect(result).toEqual({ a_b: '1', aB: '2', _x: '3' });
    });

    it('sql.query keys each row by the column names as sent', async () => {
        const client = await connectedClient();
        installMockFetch({
            columns: ['user_id', 'userId'],
            rows: [{ user_id: '1', userId: '2' }],
            rowCount: 1,
            duration: '1ms',
        });

        const result = await client.sql.query('SELECT user_id, "userId" FROM t', 'app');

        expect(result).toEqual({
            columns: ['user_id', 'userId'],
            rows: [{ user_id: '1', userId: '2' }],
            rowCount: 1,
            duration: '1ms',
        });
    });
});

// ---------------------------------------------------------------------------
// Bug 4: updateProtocol must send PATCH /v1/databases/{name}/protocol with
//         {mysql, postgresql} body. (It was named updateSQL until the name
//         was taken by the SQL settings, matching the Go SDK's
//         UpdateDatabaseProtocol / UpdateDatabaseSQL.)
// ---------------------------------------------------------------------------

describe('Bug 4 – database protocol endpoint path and body', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('sends PATCH /v1/databases/{name}/protocol with mysql+postgresql body', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            name: 'default',
            backend: 'pebble',
            protocol: { mysql: true, postgresql: false },
        });

        await client.database.updateProtocol('default', { mysql: true, postgresql: false });

        expect(calls).toHaveLength(1);
        const req = calls[0];
        const url = new URL(req.url);
        expect(url.pathname).toBe('/v1/databases/default/protocol');
        expect(req.method).toBe('PATCH');

        const body = req.body as { mysql: boolean; postgresql: boolean };
        expect(body.mysql).toBe(true);
        expect(body.postgresql).toBe(false);
    });

    it('percent-encodes the database name in the URL path', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            name: 'my db',
            backend: 'pebble',
            protocol: { mysql: false, postgresql: true },
        });

        await client.database.updateProtocol('my db', { mysql: false, postgresql: true });

        expect(calls).toHaveLength(1);
        const url = new URL(calls[0].url);
        expect(url.pathname).toBe('/v1/databases/my%20db/protocol');
    });
});

// ---------------------------------------------------------------------------
// updateEtcd turns a database's etcd v3 listener on or off with
// PATCH /v1/databases/{name}/etcd and the UpdateDatabaseEtcdRequest body;
// seal and unseal lock and unlock a passphrase barrier with POST
// /v1/databases/{name}/seal and /unseal {secret}.
// ---------------------------------------------------------------------------

describe('database etcd listener and per-database seal', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('sends PATCH /v1/databases/{name}/etcd with the listener', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ name: 'shop', backend: 'pebble' });

        await client.database.updateEtcd('shop', { enabled: true, listenAddr: '127.0.0.1:2379' });

        expect(calls).toHaveLength(1);
        const url = new URL(calls[0].url);
        expect(url.pathname).toBe('/v1/databases/shop/etcd');
        expect(calls[0].method).toBe('PATCH');
        expect(calls[0].body).toEqual({ enabled: true, listenAddr: '127.0.0.1:2379' });
    });

    it('sends the advertised client URLs only when there are any', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ name: 'my db', backend: 'pebble' });

        await client.database.updateEtcd('my db', {
            enabled: true,
            listenAddr: ':2379',
            advertiseClientUrls: ['http://db.example.com:2379'],
        });

        expect(new URL(calls[0].url).pathname).toBe('/v1/databases/my%20db/etcd');
        expect(calls[0].body).toEqual({
            enabled: true,
            listenAddr: ':2379',
            advertiseClientUrls: ['http://db.example.com:2379'],
        });
    });

    it('sends POST /v1/databases/{name}/seal with no body', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        await client.database.seal('my db');

        expect(calls).toHaveLength(1);
        expect(new URL(calls[0].url).pathname).toBe('/v1/databases/my%20db/seal');
        expect(calls[0].method).toBe('POST');
        expect(calls[0].body).toBeUndefined();
    });

    it('sends POST /v1/databases/{name}/unseal with the secret', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        await client.database.unseal('shop', 'correct horse');

        expect(calls).toHaveLength(1);
        expect(new URL(calls[0].url).pathname).toBe('/v1/databases/shop/unseal');
        expect(calls[0].method).toBe('POST');
        expect(calls[0].body).toEqual({ secret: 'correct horse' });
    });
});

// ---------------------------------------------------------------------------
// updateSQL sets a database's SQL settings -- its concurrency mode -- with
// PATCH /v1/databases/{name}/sql and a {"sql": {...}} body, the same request
// the Go SDK's UpdateDatabaseSQL sends. Omitting the settings restores the
// defaults.
// ---------------------------------------------------------------------------

describe('database SQL settings (concurrency)', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('sends PATCH /v1/databases/{name}/sql with {sql: {concurrency}}', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            name: 'shop',
           
            backend: 'pebble',
            status: 'open',
            sql: { concurrency: 'pessimistic' },
        });

        const info = await client.database.updateSQL('shop', { concurrency: 'pessimistic' });

        expect(calls).toHaveLength(1);
        const req = calls[0];
        expect(new URL(req.url).pathname).toBe('/v1/databases/shop/sql');
        expect(req.method).toBe('PATCH');
        expect(req.body).toEqual({ sql: { concurrency: 'pessimistic' } });
        expect(info.sql?.concurrency).toBe('pessimistic');
    });

    it('omitting the settings sends no sql, restoring the defaults', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ name: 'shop', backend: 'pebble', status: 'open' });

        const info = await client.database.updateSQL('shop');

        expect(calls).toHaveLength(1);
        expect(calls[0].body).toEqual({});
        expect(info.sql).toBeUndefined();
    });

    it('percent-encodes the database name', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ name: 'my db', backend: 'pebble', status: 'open' });

        await client.database.updateSQL('my db', { concurrency: 'optimistic' });

        expect(new URL(calls[0].url).pathname).toBe('/v1/databases/my%20db/sql');
    });

    it('creates a database with sql settings and protocol settings side by side', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            name: 'shop',
           
            backend: 'pebble',
            status: 'open',
            protocol: { mysql: true, postgresql: false },
            sql: { concurrency: 'pessimistic' },
        });

        const info = await client.database.create({
            name: 'shop',
           
            backend: 'pebble',
            protocol: { mysql: true, postgresql: false },
            sql: { concurrency: 'pessimistic' },
        });

        const body = calls[0].body as Record<string, unknown>;
        expect(body.protocol).toEqual({ mysql: true, postgresql: false });
        expect(body.sql).toEqual({ concurrency: 'pessimistic' });
        expect(info.protocol?.mysql).toBe(true);
        expect(info.sql?.concurrency).toBe('pessimistic');
    });
});

// ---------------------------------------------------------------------------
// updateCompaction sets a database's scheduled-compaction policy with
// PATCH /v1/databases/{name}/compaction and a {"compaction": {...}} body, the
// same request the Go SDK's UpdateDatabaseCompaction sends: camelCase
// retainRevisions/retainPeriod, exactly the server's field names. Omitting the
// policy turns it off.
// ---------------------------------------------------------------------------

describe('database compaction policy', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('sends PATCH /v1/databases/{name}/compaction with a revision policy', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            name: 'shop',
           
            backend: 'pebble',
            status: 'open',
            compaction: { mode: 'revision', retainRevisions: 1000 },
        });

        const info = await client.database.updateCompaction('shop', { mode: 'revision', retainRevisions: 1000 });

        expect(calls).toHaveLength(1);
        const req = calls[0];
        expect(new URL(req.url).pathname).toBe('/v1/databases/shop/compaction');
        expect(req.method).toBe('PATCH');
        expect(req.body).toEqual({ compaction: { mode: 'revision', retainRevisions: 1000 } });
        expect(info.compaction).toEqual({ mode: 'revision', retainRevisions: 1000 });
    });

    it('sends a period policy with its Go duration untouched', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            name: 'shop',
           
            backend: 'pebble',
            status: 'open',
            compaction: { mode: 'period', retainPeriod: '24h' },
        });

        const info = await client.database.updateCompaction('shop', { mode: 'period', retainPeriod: '24h' });

        expect(calls[0].body).toEqual({ compaction: { mode: 'period', retainPeriod: '24h' } });
        expect(info.compaction?.mode).toBe('period');
        expect(info.compaction?.retainPeriod).toBe('24h');
    });

    it('omitting the policy sends no compaction, turning it off', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ name: 'shop', backend: 'pebble', status: 'open' });

        const info = await client.database.updateCompaction('shop');

        expect(calls).toHaveLength(1);
        expect(calls[0].body).toEqual({});
        expect(info.compaction).toBeUndefined();
    });

    it('percent-encodes the database name', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ name: 'my db', backend: 'pebble', status: 'open' });

        await client.database.updateCompaction('my db', { mode: 'off' });

        expect(new URL(calls[0].url).pathname).toBe('/v1/databases/my%20db/compaction');
    });

    it('surfaces a refused policy as a transport error carrying the status', async () => {
        const client = await connectedClient();
        vi.stubGlobal('fetch', vi.fn(async () => new Response(
            JSON.stringify({ error: 'compaction: invalid policy' }),
            { status: 400, headers: { 'Content-Type': 'application/json' } },
        )));

        await expect(client.database.updateCompaction('shop', { mode: 'revision' }))
            .rejects.toMatchObject({ statusCode: 400 });
    });
});

// ---------------------------------------------------------------------------
// updateRaft, updateBarrier and updateConnection PATCH the /v1 routes the
// server registers (/v1/databases/{name}/raft|barrier|connection) with the
// bare configuration as the body, the shape the REST handlers decode.
// ---------------------------------------------------------------------------

describe('database settings updates', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('sends PATCH /v1/databases/{name}/raft with the raft config', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ name: 'shop', backend: 'pebble', status: 'open' });
        const raft = {
            clusterMode: 'distributed',
            replicaId: 2,
            discovery: 'static',
            static: { peers: ['db4.example.com:63001'], sharedSecret: 'static-secret' },
        } as const;

        await client.database.updateRaft('shop', raft);

        expect(calls).toHaveLength(1);
        expect(new URL(calls[0].url).pathname).toBe('/v1/databases/shop/raft');
        expect(calls[0].method).toBe('PATCH');
        expect(calls[0].body).toEqual(raft);
    });

    it('sends PATCH /v1/databases/{name}/barrier with the barrier config', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ name: 'shop', backend: 'pebble', status: 'open' });

        await client.database.updateBarrier('my db', { enabled: true, mode: 'shamir', sharesRequired: 2, sharesTotal: 3 });

        expect(calls).toHaveLength(1);
        expect(new URL(calls[0].url).pathname).toBe('/v1/databases/my%20db/barrier');
        expect(calls[0].method).toBe('PATCH');
        expect(calls[0].body).toEqual({ enabled: true, mode: 'shamir', sharesRequired: 2, sharesTotal: 3 });
    });

    it('sends PATCH /v1/databases/{name}/connection with the connection config', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ name: 'shop', backend: 'pebble', status: 'open' });

        await client.database.updateConnection('shop', { transport: 'grpc', address: 'db.example.com:63000' });

        expect(calls).toHaveLength(1);
        expect(new URL(calls[0].url).pathname).toBe('/v1/databases/shop/connection');
        expect(calls[0].method).toBe('PATCH');
        expect(calls[0].body).toEqual({ transport: 'grpc', address: 'db.example.com:63000' });
    });
});

// ---------------------------------------------------------------------------
// The platform's node-keyspace compaction policy: GET and PUT
// /admin/node-compaction with a {"compaction": {...}} body, the request the Go
// SDK's SetNodeCompaction sends. Omitting the policy turns it off.
// ---------------------------------------------------------------------------

describe('admin node-keyspace compaction policy', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('reads it with GET /admin/node-compaction', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ compaction: { mode: 'revision', retainRevisions: 100 } });

        const policy = await client.admin.nodeCompaction();

        expect(calls).toHaveLength(1);
        expect(new URL(calls[0].url).pathname).toBe('/admin/node-compaction');
        expect(calls[0].method).toBe('GET');
        expect(policy).toEqual({ mode: 'revision', retainRevisions: 100 });
    });

    it('reports no policy as undefined', async () => {
        const client = await connectedClient();
        installMockFetch({});

        expect(await client.admin.nodeCompaction()).toBeUndefined();
    });

    it('sets it with PUT /admin/node-compaction', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ compaction: { mode: 'period', retainPeriod: '720h' } });

        const policy = await client.admin.setNodeCompaction({ mode: 'period', retainPeriod: '720h' });

        expect(new URL(calls[0].url).pathname).toBe('/admin/node-compaction');
        expect(calls[0].method).toBe('PUT');
        expect(calls[0].body).toEqual({ compaction: { mode: 'period', retainPeriod: '720h' } });
        expect(policy).toEqual({ mode: 'period', retainPeriod: '720h' });
    });

    it('omitting the policy sends no compaction, turning it off', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        const policy = await client.admin.setNodeCompaction();

        expect(calls[0].body).toEqual({});
        expect(policy).toBeUndefined();
    });

    it('surfaces a tenant caller\'s refusal as a transport error carrying the status', async () => {
        const client = await connectedClient();
        vi.stubGlobal('fetch', vi.fn(async () => new Response(
            JSON.stringify({ error: 'permission denied' }),
            { status: 403, headers: { 'Content-Type': 'application/json' } },
        )));

        await expect(client.admin.setNodeCompaction({ mode: 'revision', retainRevisions: 1 }))
            .rejects.toMatchObject({ statusCode: 403 });
    });
});

// ---------------------------------------------------------------------------
// Minting a member-side CSR join token: POST /v1/cluster/join-tokens with a
// {"node_id": ..., "ttl_seconds": ...} body, snake_case as the Go REST
// handler (handleMintJoinToken) decodes it, and a {"token", "expires_at"}
// response the SDK converts back to camelCase.
// ---------------------------------------------------------------------------

describe('admin.mintJoinToken', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('mints with POST /v1/cluster/join-tokens, snake_case body', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ token: 'tok_abc123', expires_at: '2026-01-01T00:00:00Z' });

        const resp = await client.admin.mintJoinToken('node-7', 3600);

        expect(calls).toHaveLength(1);
        expect(new URL(calls[0].url).pathname).toBe('/v1/cluster/join-tokens');
        expect(calls[0].method).toBe('POST');
        expect(calls[0].body).toEqual({ node_id: 'node-7', ttl_seconds: 3600 });
        expect(resp).toEqual({ token: 'tok_abc123', expiresAt: '2026-01-01T00:00:00Z' });
    });

    it('omitting ttlSeconds sends 0, letting the server apply its default TTL', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ token: 'tok_def456', expires_at: '2026-01-01T01:00:00Z' });

        await client.admin.mintJoinToken('node-8');

        expect(calls[0].body).toEqual({ node_id: 'node-8', ttl_seconds: 0 });
    });

    it('surfaces a tenant caller\'s ScopeCross refusal as a transport error carrying the status', async () => {
        const client = await connectedClient();
        vi.stubGlobal('fetch', vi.fn(async () => new Response(
            JSON.stringify({ error: 'permission denied' }),
            { status: 403, headers: { 'Content-Type': 'application/json' } },
        )));

        await expect(client.admin.mintJoinToken('node-9', 60))
            .rejects.toMatchObject({ statusCode: 403 });
    });
});

// ---------------------------------------------------------------------------
// Join-request review: GET /v1/cluster/join-requests and the approve, reject
// and retire-identity POSTs, snake_case as handlers_cluster_join_request.go
// and handlers_cluster_join_identity.go decode them.
// ---------------------------------------------------------------------------

describe('admin join-request review', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('lists with GET /v1/cluster/join-requests, camelCase entries', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            requests: [{
                id: 'jr-1', node_uri: 'spiffe://qrdb/node-4', replica_id: 4,
                features: ['raft'], submitted_at: '2026-01-01T00:00:00Z', expires_at: '2026-01-01T01:00:00Z',
            }],
        });

        const got = await client.admin.listJoinRequests();

        expect(new URL(calls[0].url).pathname).toBe('/v1/cluster/join-requests');
        expect(calls[0].method).toBe('GET');
        expect(got).toEqual([{
            id: 'jr-1', nodeUri: 'spiffe://qrdb/node-4', replicaId: 4,
            features: ['raft'], submittedAt: '2026-01-01T00:00:00Z', expiresAt: '2026-01-01T01:00:00Z',
        }]);
    });

    it('an empty answer without requests is an empty list', async () => {
        const client = await connectedClient();
        installMockFetch({});
        expect(await client.admin.listJoinRequests()).toEqual([]);
    });

    it('approves, rejects and retires with snake_case bodies', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ status: 'ok' });

        await client.admin.approveJoinRequest('jr-1', 'node-4');
        await client.admin.rejectJoinRequest('jr-2', 'unknown host');
        await client.admin.retireJoinIdentity('node-5', 'decommissioned');

        expect(calls.map((c) => [c.method, new URL(c.url).pathname, c.body])).toEqual([
            ['POST', '/v1/cluster/join-requests/approve', { id: 'jr-1', node_id: 'node-4' }],
            ['POST', '/v1/cluster/join-requests/reject', { id: 'jr-2', reason: 'unknown host' }],
            ['POST', '/v1/cluster/join-identities/retire', { node_id: 'node-5', reason: 'decommissioned' }],
        ]);
    });
});

describe('admin membership and shard controls', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('promotes, adds an observer and transfers leadership with snake_case bodies', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ status: 'ok' });

        await client.admin.promoteMember(1, 4);
        await client.admin.addObserver(1, 5, 'node-5:7000', 'spiffe://qrdb/node-5');
        await client.admin.addObserver(2, 6, 'node-6:7000');
        await client.admin.transferLeadership(1, 2);

        expect(calls.map((c) => [c.method, new URL(c.url).pathname, c.body])).toEqual([
            ['POST', '/membership/promote', { shard_id: 1, replica_id: 4 }],
            ['POST', '/membership/add-observer', {
                shard_id: 1, replica_id: 5, address: 'node-5:7000', identity: 'spiffe://qrdb/node-5',
            }],
            ['POST', '/membership/add-observer', { shard_id: 2, replica_id: 6, address: 'node-6:7000' }],
            ['POST', '/membership/transfer-leadership', { shard_id: 1, replica_id: 2 }],
        ]);
    });

    it('starts a shard with POST /admin/shards', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ status: 'ok' });

        await client.admin.startShard({ shardId: 7, replicaId: 3, members: { '3': 'node-3:7000' }, join: false });
        await client.admin.startShard({ shardId: 8, replicaId: 3, join: true });

        expect(calls.map((c) => [c.method, new URL(c.url).pathname, c.body])).toEqual([
            ['POST', '/admin/shards', { shard_id: 7, replica_id: 3, join: false, members: { '3': 'node-3:7000' } }],
            ['POST', '/admin/shards', { shard_id: 8, replica_id: 3, join: true }],
        ]);
    });

    it('stops a shard with DELETE /admin/shards/{id}', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ status: 'ok' });

        await client.admin.stopShard(7);

        expect(calls[0].method).toBe('DELETE');
        expect(new URL(calls[0].url).pathname).toBe('/admin/shards/7');
    });

    it('reads state hashes with GET /admin/state-hashes, one shard param each', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            node_id: 'node-1',
            replicas: [{
                tenant_id: 't1', shard_id: 1, replica_id: 2, applied_index: 40,
                records: 12, hash: 'ab12', error: '',
            }],
        });

        const got = await client.admin.stateHashes([1, 2]);

        const url = new URL(calls[0].url);
        expect(url.pathname).toBe('/admin/state-hashes');
        expect(url.searchParams.getAll('shard')).toEqual(['1', '2']);
        expect(got).toEqual({
            nodeId: 'node-1',
            replicas: [{
                tenantId: 't1', shardId: 1, replicaId: 2, appliedIndex: 40,
                records: 12, hash: 'ab12', error: '',
            }],
        });
    });

    it('state hashes without replicas is an empty list', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ node_id: 'node-1' });

        const got = await client.admin.stateHashes();

        expect(new URL(calls[0].url).search).toBe('');
        expect(got).toEqual({ nodeId: 'node-1', replicas: [] });
    });
});

describe('audit chain verify', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('verifies the local chain with GET /v1/audit/verify', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ verified: true, files: 2, records: 30, genesis: true });

        const got = await client.audit.verifyChain();

        expect(new URL(calls[0].url).pathname).toBe('/v1/audit/verify');
        expect(got).toEqual({ verified: true, files: 2, records: 30, genesis: true });
    });

    it('verifies the replicated chain for a tenant', async () => {
        const client = await connectedClient();
        // audit.ChainContinuityReport has no JSON tags: Go field names on the wire.
        const calls = installMockFetch({ Verified: false, Reason: 'gap at 9', Records: 8, Head: 8, Low: 1, Genesis: true });

        const got = await client.audit.verifyReplicatedChain('acme');
        await client.audit.verifyReplicatedChain();

        const url = new URL(calls[0].url);
        expect(url.pathname).toBe('/v1/audit/replicated/verify');
        expect(url.searchParams.get('tenant_id')).toBe('acme');
        expect(new URL(calls[1].url).search).toBe('');
        expect(got).toEqual({ verified: false, reason: 'gap at 9', records: 8, head: 8, low: 1, genesis: true });
    });
});

// ---------------------------------------------------------------------------
// Outbound snake_case transform — camelCase SDK fields must arrive as
// snake_case in the serialized JSON body that the Go server receives.
// These are the request types that were silently broken before jsonBody()
// applied deepCamelToSnake: isolationType→isolation_type, tenantId→tenant_id,
// maxDatabases→max_databases, createRevision→create_revision, etc.
// ---------------------------------------------------------------------------

describe('Outbound transform — tenants.create sends isolation_type', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('create sends the SO fields and splits the SO credential from the tenant', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            id: 't1',
            name: 'T',
            isolation_type: 'prefix',
            admin: { username: 'admin', cert_pem: 'CERT', thumbprint: 'THUMB' },
            so: { username: 'officer', cert_pem: 'SO_CERT', thumbprint: 'SO_THUMB' },
        });

        const result = await client.tenants.create({
            id: 't1',
            name: 'T',
            adminUsername: 'admin',
            adminCsrPem: 'CSR',
            soUsername: 'officer',
            soCertPem: 'SO_CERT',
            soChainPem: 'SO_CHAIN',
            soPin: '1234',
        });

        const body = calls[0].body as Record<string, unknown>;
        expect(body['so_username']).toBe('officer');
        expect(body['so_cert_pem']).toBe('SO_CERT');
        expect(body['so_chain_pem']).toBe('SO_CHAIN');
        expect(body['so_pin']).toBe('1234');
        expect(result.so?.username).toBe('officer');
        expect(result.admin.username).toBe('admin');
        expect('so' in result.tenant).toBe(false);
    });

    it('create sends so_csr_pem and omits so when the server names no SO', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            id: 't1',
            name: 'T',
            admin: { username: 'admin', cert_pem: 'CERT', thumbprint: 'THUMB' },
        });

        const result = await client.tenants.create({
            id: 't1',
            name: 'T',
            adminUsername: 'admin',
            adminCsrPem: 'CSR',
            soCsrPem: 'SO_CSR',
        });

        expect((calls[0].body as Record<string, unknown>)['so_csr_pem']).toBe('SO_CSR');
        expect('so' in result).toBe(false);
    });

    it('isolationType is serialized as isolation_type in POST body', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            id: 't1',
            name: 'T',
            isolation_type: 'prefix',
            admin: { username: 'admin', cert_pem: 'CERT', thumbprint: 'THUMB' },
        });

        await client.tenants.create({
            id: 't1',
            name: 'T',
            isolationType: 'prefix',
            adminUsername: 'admin',
            adminCsrPem: 'CSR',
        });

        expect(calls).toHaveLength(1);
        const body = calls[0].body as Record<string, unknown>;
        // Must arrive as snake_case — Go struct tag is json:"isolation_type".
        expect(body['isolation_type']).toBe('prefix');
        // camelCase key must NOT be present.
        expect(body['isolationType']).toBeUndefined();
        expect(body['id']).toBe('t1');
        expect(body['name']).toBe('T');
        expect(body['admin_username']).toBe('admin');
        expect(body['admin_csr_pem']).toBe('CSR');
    });

    it('tenants.update sends isolation_type in PUT body', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ tenant: { id: 't1', name: 'T', isolation_type: 'prefix' } });

        await client.tenants.update('t1', { isolationType: 'prefix' });

        expect(calls).toHaveLength(1);
        const body = calls[0].body as Record<string, unknown>;
        expect(body['isolation_type']).toBe('prefix');
        expect(body['isolationType']).toBeUndefined();
    });

    it('tenants.update sends description and metadata in PUT body, metadata keys as written', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ id: 't1', name: 'T' });

        await client.tenants.update('t1', {
            description: 'Billing tenant',
            metadata: { costCenter: 'cc-1', cost_center: 'cc-2' },
        });

        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('PUT');
        const body = calls[0].body as Record<string, unknown>;
        expect(body['description']).toBe('Billing tenant');
        expect(body['metadata']).toEqual({ costCenter: 'cc-1', cost_center: 'cc-2' });
    });

    it('tenants.update sends "" and {} to clear', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ id: 't1', name: 'T' });

        await client.tenants.update('t1', { description: '', metadata: {} });

        const body = calls[0].body as Record<string, unknown>;
        expect(Object.keys(body)).toContain('description');
        expect(body['description']).toBe('');
        expect(Object.keys(body)).toContain('metadata');
        expect(body['metadata']).toEqual({});
    });

    it('tenants.get keeps metadata keys as the server wrote them', async () => {
        const client = await connectedClient();
        installMockFetch({
            id: 't1',
            name: 'T',
            description: 'd',
            metadata: { cost_center: 'cc-2', costCenter: 'cc-1', 'team-name': 'ops' },
        });

        const resp = await client.tenants.get('t1');

        expect(resp.tenant.description).toBe('d');
        expect(resp.tenant.metadata).toEqual({ cost_center: 'cc-2', costCenter: 'cc-1', 'team-name': 'ops' });
    });
});

describe('Outbound transform — tenants.barrierInit sends tenant_id', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('tenantId is serialized as tenant_id', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        await client.tenants.barrierInit({ tenantId: 'abc', threshold: 2, shares: 3 });

        // init/begin, then init/complete.
        expect(calls).toHaveLength(2);
        const body = calls[1].body as Record<string, unknown>;
        expect(body['tenant_id']).toBe('abc');
        expect(body['tenantId']).toBeUndefined();
        expect(body['threshold']).toBe(2);
        expect(body['shares']).toBe(3);
    });
});

describe('Outbound transform — tenants.updateQuotas sends snake_case quota fields', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('POSTs a FLAT snake_case quota body (no wrapper, no tenant_id)', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ id: 'q1' });

        await client.tenants.updateQuotas({
            tenantId: 'q1',
            quotas: {
                maxDatabases: 5,
                maxDedicatedWalGroups: 2,
                maxRaftGroups: 3,
                maxReplicasPerGroup: 3,
                maxTotalReplicas: 9,
                maxCollections: 10,
                maxKeys: 1000,
                maxStorageBytes: 500000,
                maxDatabaseSizeBytes: 250000,
                maxUsers: 20,
                maxRoles: 10,
                maxCertificates: 50,
                maxBackups: 5,
                maxVectorDims: 512,
                maxTsMetrics: 100,
            },
        });

        expect(calls).toHaveLength(1);
        // The canonical REST route is POST /v1/tenants/{id}/quotas with a flat
        // body decoded into setTenantQuotasRequest (top-level max_* fields).
        expect(calls[0].method).toBe('POST');
        expect(calls[0].url).toContain('/v1/tenants/q1/quotas');
        const body = calls[0].body as Record<string, unknown>;
        // The flat quota fields appear at the top level, not under a wrapper.
        expect(body['quotas']).toBeUndefined();
        expect(body['tenant_id']).toBeUndefined();
        expect(body['max_databases']).toBe(5);
        expect(body['max_keys']).toBe(1000);
        // The handler's tag is max_ts_metrics; maxTSMetrics would go out as
        // max_t_s_metrics and the quota would be dropped.
        expect(body['max_ts_metrics']).toBe(100);
        expect(body['max_t_s_metrics']).toBeUndefined();
        expect(body['max_storage_bytes']).toBe(500000);
        expect(body['max_database_size_bytes']).toBe(250000);
        expect(body['max_raft_groups']).toBe(3);
        expect(body['max_replicas_per_group']).toBe(3);
        expect(body['max_total_replicas']).toBe(9);
        expect(body['max_users']).toBe(20);
        expect(body['max_dedicated_wal_groups']).toBe(2);
        // camelCase originals must not appear.
        expect(body['maxDatabases']).toBeUndefined();
        expect(body['maxKeys']).toBeUndefined();
    });
});

describe('tenants.updateQuotas round-trips every TenantQuotas field, max_sqlite_databases included (#2109)', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    // Every field of TenantQuotas with its REST wire name
    // (setTenantQuotasRequest, pkg/api/rest/handlers_tenants.go). The
    // real-backend round-trip spec sends all of them; max_sqlite_databases is
    // field 17 (docs/multi-tenancy/engineering.md).
    const fields: ReadonlyArray<readonly [string, string, number]> = [
        ['maxDatabases', 'max_databases', 5],
        ['maxRaftGroups', 'max_raft_groups', 3],
        ['maxReplicasPerGroup', 'max_replicas_per_group', 4],
        ['maxTotalReplicas', 'max_total_replicas', 9],
        ['maxDedicatedWalGroups', 'max_dedicated_wal_groups', 2],
        ['maxSqliteDatabases', 'max_sqlite_databases', 7],
        ['maxCollections', 'max_collections', 10],
        ['maxKeys', 'max_keys', 1000],
        ['maxStorageBytes', 'max_storage_bytes', 500000],
        ['maxDatabaseSizeBytes', 'max_database_size_bytes', 250000],
        ['maxUsers', 'max_users', 20],
        ['maxRoles', 'max_roles', 11],
        ['maxCertificates', 'max_certificates', 50],
        ['maxBackups', 'max_backups', 6],
        ['maxVectorDims', 'max_vector_dims', 512],
        ['maxTsMetrics', 'max_ts_metrics', 100],
    ];

    it('sends each field under its wire name and reads each back from the tenant', async () => {
        const client = await connectedClient();
        const quotas: Record<string, number> = {};
        const wire: Record<string, number> = {};
        for (const [sdk, json, v] of fields) {
            quotas[sdk] = v;
            wire[json] = v;
        }
        const calls = installMockFetch({ id: 'q1', name: 'Q One', status: 'active', quotas: wire });

        const resp = await client.tenants.updateQuotas({
            tenantId: 'q1',
            quotas: quotas as unknown as TenantQuotas,
        });

        expect(calls).toHaveLength(1);
        expect(calls[0].body).toEqual(wire);
        expect(resp.tenant.quotas).toEqual(quotas);
        expect(resp.tenant.quotas?.maxSqliteDatabases).toBe(7);
    });

    it('sends 0 and -1 as given and leaves an absent quota out', async () => {
        const client = await connectedClient();
        const wire = { max_databases: 0, max_keys: -1 };
        const calls = installMockFetch({ id: 'q1', name: 'Q One', status: 'active', quotas: wire });

        const resp = await client.tenants.updateQuotas({
            tenantId: 'q1',
            quotas: { maxDatabases: 0, maxKeys: -1 },
        });

        expect(calls[0].body).toEqual(wire);
        expect(resp.tenant.quotas).toEqual({ maxDatabases: 0, maxKeys: -1 });
        expect(resp.tenant.quotas?.maxUsers).toBeUndefined();
    });
});

describe('tenant layer limits and entitlements cross the wire by the names they are given (#3741)', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    const limits = { 'media.max_streams': 12, 'media.max_rooms': 0, 'other.max_seats': -1 };
    const grants = {
        'media.can_record': { granted: true },
        'media.video_codecs': { names: ['av1', 'opus'] },
    };
    const wire = {
        id: 'acme',
        name: 'Acme',
        status: 'active',
        quotas: { layers: limits },
        entitlements: { layers: grants },
        plan: 'silver',
        plan_request: {
            plan: 'gold',
            quotas: { max_keys: 9, layers: { 'media.max_streams': 50 } },
            entitlements: { layers: { 'media.can_record': { granted: true } } },
            requested_at: '2026-01-02T03:04:05Z',
        },
        not_enforced: ['other.max_seats'],
        // The one mock answers the capability report as well.
        activeFeatures: ['tenant-plan-record'],
    };

    it('sends the layers of an update unchanged', async () => {
        const client = await connectedClient();
        const calls = installMockFetch(wire);

        await client.tenants.updateQuotas({ tenantId: 'acme', quotas: { maxKeys: 9, layers: limits } });
        await client.tenants.updateEntitlements({ tenantId: 'acme', entitlements: { layers: grants } });

        expect(calls.filter((c) => c.method !== 'GET').map((c) => c.body))
            .toEqual([{ max_keys: 9, layers: limits }, { layers: grants }]);
    });

    for (const activeFeatures of [undefined, [], ['pending-user-ttl']]) {
        it(`sends no update with layers to a server that reports ${JSON.stringify(activeFeatures)}`, async () => {
            const client = await connectedClient();
            const calls = installMockFetch({ ...wire, activeFeatures });

            await expect(client.tenants.updateQuotas({ tenantId: 'acme', quotas: { layers: limits } }))
                .rejects.toBeInstanceOf(UnsupportedOptionError);
            await expect(client.tenants.updateEntitlements({ tenantId: 'acme', entitlements: { layers: grants } }))
                .rejects.toBeInstanceOf(UnsupportedOptionError);

            expect(calls.filter((c) => c.method !== 'GET')).toHaveLength(0);
        });
    }

    it('reads the layers, the plan, its request and the names not enforced', async () => {
        const client = await connectedClient();
        installMockFetch(wire);

        const { tenant } = await client.tenants.updateQuotas({ tenantId: 'acme', quotas: {} });

        expect(tenant.quotas).toEqual({ layers: limits });
        expect(tenant.entitlements).toEqual({ layers: grants });
        expect(tenant.plan).toBe('silver');
        expect(tenant.planRequest).toEqual({
            plan: 'gold',
            quotas: { maxKeys: 9, layers: { 'media.max_streams': 50 } },
            entitlements: { layers: { 'media.can_record': { granted: true } } },
            requestedAt: '2026-01-02T03:04:05Z',
        });
        expect(tenant.notEnforced).toEqual(['other.max_seats']);
    });
});

describe('Outbound transform — tenants.updateEntitlements PATCHes snake_case fields', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('sends a PATCH to /entitlements with snake_case entitlement fields', async () => {
        const client = await connectedClient();
        // The real PATCH /v1/tenants/{id}/entitlements handler returns the BARE
        // updated tenant (not a {tenant} wrapper), exactly like the quotas
        // handler. The SDK must wrap it to honor UpdateTenantEntitlementsResponse.
        const calls = installMockFetch({ id: 'e1', name: 'E One' });

        const resp = await client.tenants.updateEntitlements({
            tenantId: 'e1',
            entitlements: {
                allowedIsolationModes: ['prefix', 'volume'],
                allowDedicatedRaft: true,
                allowVolumeStorage: false,
            },
        });

        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('PATCH');
        expect(calls[0].url).toContain('/v1/tenants/e1/entitlements');
        const body = calls[0].body as Record<string, unknown>;
        expect(body['allowed_isolation_modes']).toEqual(['prefix', 'volume']);
        expect(body['allow_dedicated_raft']).toBe(true);
        expect(body['allow_volume_storage']).toBe(false);
        // camelCase originals must not appear.
        expect(body['allowDedicatedRaft']).toBeUndefined();
        // The bare-tenant response is wrapped to match the SDK contract so the
        // UI can read resp.tenant (mirrors updateQuotas).
        expect(resp.tenant.id).toBe('e1');
    });
});

describe('Outbound transform — membership endpoints preserve existing snake_case', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('addMember hand-written shard_id/replica_id survive deepCamelToSnake', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        await client.admin.addMember(7, 3, '10.0.0.1:63001');

        expect(calls).toHaveLength(1);
        const body = calls[0].body as Record<string, unknown>;
        // These were hand-written snake_case — must not double-transform.
        expect(body['shard_id']).toBe(7);
        expect(body['replica_id']).toBe(3);
        expect(body['address']).toBe('10.0.0.1:63001');
    });

    it('removeMember preserves shard_id and replica_id', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        await client.admin.removeMember(2, 1);

        expect(calls).toHaveLength(1);
        const body = calls[0].body as Record<string, unknown>;
        expect(body['shard_id']).toBe(2);
        expect(body['replica_id']).toBe(1);
    });

    it('requestSnapshot preserves shard_id', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        await client.admin.requestSnapshot(5);

        expect(calls).toHaveLength(1);
        const body = calls[0].body as Record<string, unknown>;
        expect(body['shard_id']).toBe(5);
    });
});

describe('Outbound transform — users.create body contains correct field names', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('users.create username is emitted unchanged', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ id: 'u1', username: 'alice' });

        // SDK CreateUserRequest uses tenantId/roleIds (camelCase with lowercase d/s).
        // deepCamelToSnake converts them to tenant_id/role_ids which are correct
        // snake_case equivalents. The Go handler uses json:"tenantID"/json:"roleIDs"
        // (uppercase acronyms), which is a pre-existing server-side inconsistency
        // separate from the camelCase outbound bug fixed here.
        await client.users.create({ username: 'alice' });

        expect(calls).toHaveLength(1);
        const body = calls[0].body as Record<string, unknown>;
        expect(body['username']).toBe('alice');
    });

    it('users.create roleIds is serialized as role_ids (snake_case of SDK field)', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ id: 'u1', username: 'bob' });

        await client.users.create({ username: 'bob', roleIds: ['editor', 'viewer'] });

        expect(calls).toHaveLength(1);
        const body = calls[0].body as Record<string, unknown>;
        expect(body['role_ids']).toEqual(['editor', 'viewer']);
        // camelCase key must not appear.
        expect(body['roleIds']).toBeUndefined();
    });
});

// ---------------------------------------------------------------------------
// Inbound transform — kv.scan must base64-decode each value so the REST client
// returns the same plaintext the Wails client does (KVBinding.Scan uses
// string(v)) and stays consistent with the REST single-key get(). Go marshals
// the scan response's map[string][]byte as base64, so undecoded values would
// surface base64 in the UI and corrupt edits on save.
// ---------------------------------------------------------------------------

describe('Inbound transform — kv.scan base64-decodes values to plaintext', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('decodes base64 scan values to UTF-8 plaintext', async () => {
        const client = await connectedClient();
        // "aGVsbG8tZW5jcnlwdGVkLXdvcmxk" === base64("hello-encrypted-world").
        installMockFetch({ pairs: { 'chrometest/key1': 'aGVsbG8tZW5jcnlwdGVkLXdvcmxk' } });

        const result = await client.kv.scan('chrometest');

        expect(result).toEqual({ 'chrometest/key1': 'hello-encrypted-world' });
    });

    it('decodes multibyte UTF-8 scan values correctly', async () => {
        const client = await connectedClient();
        // "aMOpbGxv" === base64(UTF-8 bytes of "héllo").
        installMockFetch({ pairs: { 'chrometest/accent': 'aMOpbGxv' } });

        const result = await client.kv.scan('chrometest');

        expect(result).toEqual({ 'chrometest/accent': 'héllo' });
    });
});

// ---------------------------------------------------------------------------
// mvcc.restoreToRevision — request encodes prefix/keys as base64, response
// decodes changes/conflicts keys back to plaintext.
// ---------------------------------------------------------------------------

describe('mvcc.restoreToRevision wire contract', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('POSTs /kv/restore with base64-encoded prefix and snake_case fields', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            revision: 5,
            changes: [],
            applied: 0,
            skipped: 0,
            conflicted: 0,
            dry_run: false,
        });

        await client.mvcc.restoreToRevision({ revision: 5, prefix: 'prefix' });

        expect(calls).toHaveLength(1);
        const url = new URL(calls[0].url);
        expect(url.pathname).toBe('/kv/restore');
        expect(calls[0].method).toBe('POST');
        // "cHJlZml4" === base64("prefix").
        expect(calls[0].body).toEqual({ revision: 5, prefix: 'cHJlZml4' });
    });

    it('POSTs base64-encoded keys, dry_run, and force', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            revision: 5,
            changes: [],
            applied: 0,
            skipped: 0,
            conflicted: 0,
            dry_run: true,
        });

        await client.mvcc.restoreToRevision({
            revision: 5,
            keys: ['a', 'b'],
            dryRun: true,
            force: true,
        });

        expect(calls).toHaveLength(1);
        // "YQ==" === base64("a"), "Yg==" === base64("b").
        expect(calls[0].body).toEqual({
            revision: 5,
            keys: ['YQ==', 'Yg=='],
            dry_run: true,
            force: true,
        });
    });

    it('decodes response changes/conflicts key fields from base64 to plaintext', async () => {
        const client = await connectedClient();
        installMockFetch({
            revision: 5,
            changes: [
                { key: 'aGVsbG8=', action: 'revert', from_revision: 9, to_revision: 5, value_bytes: 3 },
            ],
            conflicts: [
                { key: 'd29ybGQ=', action: 'revert', from_revision: 9, to_revision: 5, value_bytes: 3 },
            ],
            applied: 1,
            skipped: 0,
            conflicted: 1,
            dry_run: false,
        });

        const result = await client.mvcc.restoreToRevision({ revision: 5, prefix: 'p' });

        expect(result.revision).toBe(5);
        expect(result.applied).toBe(1);
        expect(result.conflicted).toBe(1);
        expect(result.changes[0].key).toBe('hello');
        // snake_case → camelCase field transform applied automatically.
        expect(result.changes[0].fromRevision).toBe(9);
        expect(result.changes[0].toRevision).toBe(5);
        expect(result.changes[0].valueBytes).toBe(3);
        expect(result.conflicts?.[0]?.key).toBe('world');
    });
});

// ---------------------------------------------------------------------------
// Active-database scope — a databaseScoped() client injects X-QRDB-Database on
// data-plane requests, the unscoped client never sends it, and management/admin
// requests never carry it even on a scoped client.
// ---------------------------------------------------------------------------

describe('Active-database scope — X-QRDB-Database header injection', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('scoped kv.put sends X-QRDB-Database: db2', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        await client.databaseScoped('db2').kv.put('k', 'v');

        expect(calls).toHaveLength(1);
        expect(calls[0].headers['x-qrdb-database']).toBe('db2');
    });

    it('scoped kv.get sends X-QRDB-Database: db2', async () => {
        const client = await connectedClient();
        const calls = installMockFetch('value');

        await client.databaseScoped('db2').kv.get('k');

        expect(calls).toHaveLength(1);
        const url = new URL(calls[0].url);
        expect(url.pathname).toBe('/kv/k');
        expect(calls[0].headers['x-qrdb-database']).toBe('db2');
    });

    it('scoped kv.scan sends X-QRDB-Database: db2', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ pairs: {} });

        await client.databaseScoped('db2').kv.scan('prefix');

        expect(calls).toHaveLength(1);
        const url = new URL(calls[0].url);
        expect(url.pathname).toBe('/kv/scan');
        expect(calls[0].headers['x-qrdb-database']).toBe('db2');
    });

    it('scoped data-plane calls beyond kv also carry the header', async () => {
        const client = await connectedClient().then((c) => c.databaseScoped('analytics'));
        const calls = installMockFetch({ succeeded: true, revision: 1, responses: [] });

        await client.transaction.execute({ compares: [], successOps: [], failureOps: [] });
        await client.index.list();
        await client.lease.list();

        expect(calls).toHaveLength(3);
        for (const call of calls) {
            expect(call.headers['x-qrdb-database']).toBe('analytics');
        }
    });

    // RAG (/v1/rag/*) is data plane (#2016): a scoped client must send the
    // header so ingest/query/list resolve the opened database, not system.
    // There is no public TS RAG client yet, so the test drives the client's
    // own scope-aware request path directly.
    it.each([
        ['/v1/rag/ingest', 'POST'],
        ['/v1/rag/query', 'POST'],
        ['/v1/rag/documents?namespace=x', 'GET'],
    ])('scoped RAG call %s carries X-QRDB-Database', async (path, method) => {
        const client = await connectedClient().then((c) => c.databaseScoped('raga'));
        const calls = installMockFetch({});
        const raw = client as unknown as {
            fetchJSON(path: string, init?: RequestInit): Promise<unknown>;
        };

        await raw.fetchJSON(path, { method });

        expect(calls).toHaveLength(1);
        expect(calls[0].headers['x-qrdb-database']).toBe('raga');
    });

    it('a path that only starts with "/v1/rag" text is not data plane', async () => {
        const client = await connectedClient().then((c) => c.databaseScoped('raga'));
        const calls = installMockFetch({});
        const raw = client as unknown as {
            fetchJSON(path: string, init?: RequestInit): Promise<unknown>;
        };

        await raw.fetchJSON('/v1/ragged', { method: 'GET' });

        expect(calls).toHaveLength(1);
        expect(calls[0].headers['x-qrdb-database']).toBeUndefined();
    });

    it('unscoped client sends NO X-QRDB-Database header', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        await client.kv.put('k', 'v');

        expect(calls).toHaveLength(1);
        expect(calls[0].headers['x-qrdb-database']).toBeUndefined();
    });

    it('databaseScoped("") returns an unscoped client (no header)', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        await client.databaseScoped('').kv.put('k', 'v');

        expect(calls).toHaveLength(1);
        expect(calls[0].headers['x-qrdb-database']).toBeUndefined();
    });

    it('databaseScoped("system") returns an unscoped client (no header)', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        await client.databaseScoped('system').kv.put('k', 'v');

        expect(calls).toHaveLength(1);
        expect(calls[0].headers['x-qrdb-database']).toBeUndefined();
    });

    it('admin call on a scoped client does NOT carry the header (databases.list)', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ databases: [] });

        await client.databaseScoped('db2').database.list();

        expect(calls).toHaveLength(1);
        const url = new URL(calls[0].url);
        expect(url.pathname).toBe('/v1/databases/list');
        expect(calls[0].headers['x-qrdb-database']).toBeUndefined();
    });

    it('admin call on a scoped client does NOT carry the header (users.list)', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ users: [], total: 0 });

        await client.databaseScoped('db2').users.list({});

        expect(calls).toHaveLength(1);
        const url = new URL(calls[0].url);
        expect(url.pathname).toBe('/users/list');
        expect(calls[0].headers['x-qrdb-database']).toBeUndefined();
    });

    it('does not mutate the source client when scoping', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        client.databaseScoped('db2');
        // The original client remains unscoped after deriving a scoped one.
        await client.kv.put('k', 'v');

        expect(calls).toHaveLength(1);
        expect(calls[0].headers['x-qrdb-database']).toBeUndefined();
    });
});

// ---------------------------------------------------------------------------
// database.create carries the per-database barrier passphrase: the server
// initializes the barrier from barrier.secret when barrier.enabled is set.
// ---------------------------------------------------------------------------

describe('Outbound — database.create sends the barrier secret', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('posts barrier.enabled, mode and secret to /v1/databases', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ name: 'orders', backend: 'pebble', status: 'open' });

        await client.database.create({
            name: 'orders',
           
            backend: 'pebble',
            dataDir: '/var/lib/qrdb/orders',
            barrier: { enabled: true, mode: 'passphrase', secret: 'correct horse' },
        });

        expect(calls).toHaveLength(1);
        expect(calls[0].url).toBe('https://localhost:63002/v1/databases');
        expect(calls[0].method).toBe('POST');
        const body = calls[0].body as { barrier: Record<string, unknown> };
        expect(body.barrier).toEqual({ enabled: true, mode: 'passphrase', secret: 'correct horse' });
    });
});

// ---------------------------------------------------------------------------
// Certs: issueCert / enrollCert send their PEM fields VERBATIM (literal
// camelCase wire tags: csrPEM, certPEM, chainPEM — see
// sdk/go/transport/auth_types.go IssueCertRequest/EnrollCertRequest). The
// deepCamelToSnake transform jsonBody() applies elsewhere would mangle
// "csrPEM" into "csr_p_e_m"; these two verbs must bypass it.
// ---------------------------------------------------------------------------

describe('Certs — issueCert/enrollCert send literal camelCase PEM fields', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('issueCert posts to /certs/issue with csrPEM verbatim', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            userID: '1',
            username: 'alice',
            tenantID: 't1',
            certPEM: 'CERT',
            serial: 'abc123',
            thumbprint: 'THUMB',
            notAfter: '2027-01-01T00:00:00Z',
        });

        const result = await client.certs.issueCert({ username: 'alice', csrPEM: 'CSR', ttl: '8760h' });

        expect(calls).toHaveLength(1);
        expect(calls[0].url).toBe('https://localhost:63002/certs/issue');
        expect(calls[0].method).toBe('POST');
        const body = calls[0].body as Record<string, unknown>;
        expect(body['csrPEM']).toBe('CSR');
        expect(body['username']).toBe('alice');
        expect(body['ttl']).toBe('8760h');
        // The mangled snake form must NOT appear.
        expect(body['csr_p_e_m']).toBeUndefined();
        // userID crosses the wire as a string (json:"userID,string") because
        // uint64 Snowflakes exceed Number.MAX_SAFE_INTEGER.
        expect(result.userID).toBe('1');
        expect(result.certPEM).toBe('CERT');
        expect(result.tenantID).toBe('t1');
    });

    it('enrollCert posts to /certs/enroll with certPEM/chainPEM verbatim', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            userID: '2',
            username: 'bob',
            tenantID: 't1',
            certPEM: 'LEAF',
            thumbprint: 'THUMB2',
            notAfter: '2027-01-01T00:00:00Z',
        });

        await client.certs.enrollCert({ username: 'bob', certPEM: 'LEAF', chainPEM: 'CHAIN' });

        expect(calls).toHaveLength(1);
        expect(calls[0].url).toBe('https://localhost:63002/certs/enroll');
        const body = calls[0].body as Record<string, unknown>;
        expect(body['certPEM']).toBe('LEAF');
        expect(body['chainPEM']).toBe('CHAIN');
        expect(body['cert_p_e_m']).toBeUndefined();
    });

    it('export builds the archive locally and sends nothing to the server', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ pkcs12: 'BASE64DATA' });

        await expect(
            client.certs.export({ certPEM: 'LEAF', keyPEM: 'KEY', passphrase: 'secret' }),
        ).rejects.toBeInstanceOf(CertExportError);

        // No request at all: a private key never leaves this process.
        expect(calls).toHaveLength(0);
    });

    it('issueCertWithLocalKey throws DesktopOnlyError on REST transport', async () => {
        const client = await connectedClient();
        await expect(client.certs.issueCertWithLocalKey('alice')).rejects.toThrow();
    });
});

// ---------------------------------------------------------------------------
// Invitations: invite/redeem send literal camelCase fields, and redeem works
// with NO prior connect() call -- it is the one capability reachable with no
// credential at all.
// ---------------------------------------------------------------------------

describe('Invitations — invite/redeem send literal camelCase fields', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('invite posts to /users/invite with roleIDs/keyPinFingerprint verbatim', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            id: '3',
            token: 'a94e3f1b',
            expiresAt: '2027-01-01T00:00:00Z',
            userID: '9',
            username: 'alice',
            tenantID: 't1',
            created: true,
            keyPinFingerprint: 'FP',
        });

        const result = await client.invitations.invite({
            username: 'alice',
            email: 'alice@acme.com',
            roleIDs: ['op-role'],
            keyPinFingerprint: 'FP',
        });

        expect(calls).toHaveLength(1);
        expect(calls[0].url).toBe('https://localhost:63002/users/invite');
        expect(calls[0].method).toBe('POST');
        const body = calls[0].body as Record<string, unknown>;
        expect(body['roleIDs']).toEqual(['op-role']);
        expect(body['keyPinFingerprint']).toBe('FP');
        // The mangled snake form must NOT appear.
        expect(body['role_i_ds']).toBeUndefined();
        // userID/id cross the wire as strings (json:"...,string") because
        // uint64 Snowflakes exceed Number.MAX_SAFE_INTEGER.
        expect(result.id).toBe('3');
        expect(result.userID).toBe('9');
        expect(result.token).toBe('a94e3f1b');
        expect(result.created).toBe(true);
    });

    it('redeem posts to /invitations/redeem with csrPEM/certPEM/chainPEM verbatim, with NO prior connect()', async () => {
        // Deliberately NOT connectedClient(): redeem is the one call an
        // unconnected client may make.
        const calls = installMockFetch({
            userID: '9',
            username: 'alice',
            tenantID: 't1',
            certPEM: 'CERT',
            thumbprint: 'THUMB',
            notAfter: '2027-01-01T00:00:00Z',
        });
        const client = new RestClient('https://localhost:63002');

        const result = await client.invitations.redeem({
            tenantID: 't1',
            token: 'a94e3f1b',
            csrPEM: 'CSR',
            certPEM: 'LEAF',
            chainPEM: 'CHAIN',
        });

        expect(calls).toHaveLength(1);
        expect(calls[0].url).toBe('https://localhost:63002/invitations/redeem');
        expect(calls[0].method).toBe('POST');
        const body = calls[0].body as Record<string, unknown>;
        expect(body['csrPEM']).toBe('CSR');
        expect(body['certPEM']).toBe('LEAF');
        expect(body['chainPEM']).toBe('CHAIN');
        expect(body['tenantID']).toBe('t1');
        expect(body['csr_p_e_m']).toBeUndefined();
        expect(result.userID).toBe('9');
        expect(result.certPEM).toBe('CERT');
    });
});

// ---------------------------------------------------------------------------
// Tenants: trust anchors and the admin-onboarding create response.
// ---------------------------------------------------------------------------

describe('Certs — delegation policies', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('putDelegationPolicy posts exactly {principal, scope, ttl} verbatim', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ tenantID: 'acme', principal: 'svc-ci', scope: ['kv:read'], ttl: '2h0m0s' });

        const p = await client.certs.putDelegationPolicy({ principal: 'svc-ci', scope: ['kv:read'], ttl: '2h' });

        expect(calls).toHaveLength(1);
        expect(new URL(calls[0].url).pathname).toBe('/certs/delegate/policies');
        expect(calls[0].method).toBe('POST');
        expect(calls[0].body).toEqual({ principal: 'svc-ci', scope: ['kv:read'], ttl: '2h' });
        expect(p).toEqual({ tenantID: 'acme', principal: 'svc-ci', scope: ['kv:read'], ttl: '2h0m0s' });
    });

    it('listDelegationPolicies GETs and decodes policies keeping tenantID', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            policies: [{ tenantID: 'acme', principal: 'svc-ci', scope: ['kv:read', 'kv:write'], ttl: '1h0m0s' }],
        });

        const list = await client.certs.listDelegationPolicies();

        expect(calls).toHaveLength(1);
        expect(new URL(calls[0].url).pathname).toBe('/certs/delegate/policies');
        expect(calls[0].method).toBe('GET');
        expect(list).toEqual([{ tenantID: 'acme', principal: 'svc-ci', scope: ['kv:read', 'kv:write'], ttl: '1h0m0s' }]);
    });

    it('listDelegationPolicies returns [] for a tenant with no policies', async () => {
        const client = await connectedClient();
        installMockFetch({ policies: [] });

        await expect(client.certs.listDelegationPolicies()).resolves.toEqual([]);
    });

    it('deleteDelegationPolicy path-escapes the principal and accepts 204', async () => {
        const client = await connectedClient();
        const calls: { url: string; method: string }[] = [];
        vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
            calls.push({ url: String(input), method: init?.method ?? 'GET' });
            return new Response(null, { status: 204 });
        }));

        await client.certs.deleteDelegationPolicy('svc/ci bot');

        expect(calls).toHaveLength(1);
        expect(calls[0].method).toBe('DELETE');
        expect(new URL(calls[0].url).pathname).toBe('/certs/delegate/policies/svc%2Fci%20bot');
    });

    it('a 403 on put throws an error carrying the server reason', async () => {
        const client = await connectedClient();
        vi.stubGlobal('fetch', vi.fn(async () => new Response(
            JSON.stringify({ error: 'service: delegation denied: system tenant cannot delegate' }),
            { status: 403, headers: { 'Content-Type': 'application/json' } },
        )));

        const err = await client.certs.putDelegationPolicy({ principal: 'svc', scope: ['kv:read'] }).catch((e: unknown) => e);
        expect(err).toMatchObject({ statusCode: 403 });
        expect(String((err as Error).message)).toContain('delegation denied');
    });

    it.each([403, 501])('a %i on list throws and is never resolved to an empty list', async (status) => {
        const client = await connectedClient();
        vi.stubGlobal('fetch', vi.fn(async () => new Response(
            JSON.stringify({ error: 'refused' }),
            { status, headers: { 'Content-Type': 'application/json' } },
        )));

        await expect(client.certs.listDelegationPolicies()).rejects.toMatchObject({ statusCode: status });
    });
});

describe('Tenants — trust anchors', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('addTrustAnchors posts certs_pem to /v1/tenants/{id}/trust-anchors', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({
            anchors: [
                {
                    fingerprint: 'ab:cd',
                    subject: 'CN=Root',
                    not_before: '2026-01-01T00:00:00Z',
                    not_after: '2036-01-01T00:00:00Z',
                    cert_pem: 'CA_CERT',
                    added_at: '2026-01-01T00:00:00Z',
                },
            ],
        });

        const result = await client.tenants.addTrustAnchors('t1', 'CA_CERT_PEM');

        expect(calls).toHaveLength(1);
        expect(calls[0].url).toBe('https://localhost:63002/v1/tenants/t1/trust-anchors');
        expect(calls[0].method).toBe('POST');
        const body = calls[0].body as Record<string, unknown>;
        expect(body['certs_pem']).toBe('CA_CERT_PEM');
        expect(result.anchors).toHaveLength(1);
        expect(result.anchors[0].fingerprint).toBe('ab:cd');
        expect(result.anchors[0].notBefore).toBe('2026-01-01T00:00:00Z');
        expect(result.anchors[0].certPem).toBe('CA_CERT');
    });

    it('listTrustAnchors GETs /v1/tenants/{id}/trust-anchors', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({ anchors: [] });

        await client.tenants.listTrustAnchors('t1');

        expect(calls).toHaveLength(1);
        expect(calls[0].url).toBe('https://localhost:63002/v1/tenants/t1/trust-anchors');
        expect(calls[0].method).toBe('GET');
    });

    it('removeTrustAnchor DELETEs /v1/tenants/{id}/trust-anchors/{fingerprint}', async () => {
        const client = await connectedClient();
        const calls = installMockFetch({});

        await client.tenants.removeTrustAnchor('t1', 'ab:cd');

        expect(calls).toHaveLength(1);
        expect(calls[0].url).toBe('https://localhost:63002/v1/tenants/t1/trust-anchors/ab%3Acd');
        expect(calls[0].method).toBe('DELETE');
    });
});

describe('Tenants — create() splits the flattened admin-onboarding response', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('wraps the flat {...tenant, admin} wire body into {tenant, admin}', async () => {
        const client = await connectedClient();
        installMockFetch({
            id: 't1',
            name: 'Acme',
            isolation_type: 'prefix',
            created_at: '2026-01-01T00:00:00Z',
            updated_at: '2026-01-01T00:00:00Z',
            admin: {
                user_id: '42',
                username: 'admin',
                cert_pem: 'ADMIN_CERT',
                serial: 'ser-1',
                thumbprint: 'THUMB',
                awaits_barrier_init: false,
            },
        });

        const result = await client.tenants.create({
            id: 't1',
            name: 'Acme',
            isolationType: 'prefix',
            adminUsername: 'admin',
            adminCsrPem: 'CSR',
        });

        expect(result.tenant.id).toBe('t1');
        expect(result.tenant.name).toBe('Acme');
        expect((result.tenant as unknown as Record<string, unknown>)['admin']).toBeUndefined();
        // userId crosses the wire as a string (json:"user_id,omitempty,string")
        // because uint64 Snowflakes exceed Number.MAX_SAFE_INTEGER.
        expect(result.admin.userId).toBe('42');
        expect(result.admin.username).toBe('admin');
        expect(result.admin.certPem).toBe('ADMIN_CERT');
        expect(result.admin.awaitsBarrierInit).toBe(false);
    });
});
