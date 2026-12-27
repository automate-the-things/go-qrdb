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
 * Wire contract for the KV read/write options and the guarded verbs (#1880):
 *
 * - REST: get sends ?consistency=, put sends ?write_mode= (pkg/api/rest
 *   consistency.go); putIfAbsent and compareAndSwap POST the handler's json
 *   tags with Go []byte fields base64-encoded (handlers_guarded.go) and read
 *   back {stored} / {swapped}.
 * - Wails: the options route to KVBinding.GetWithConsistency /
 *   PutWithMode, and the guarded verbs to KVBinding.PutIfAbsent /
 *   CompareAndSwap, each with the scoped database first.
 */

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { RestClient } from '../src/index.js';
import { WailsClient } from '../src/wails.js';

interface Seen {
    method: string;
    path: string;
    search: string;
    body: unknown;
}

function b64(s: string): string {
    // Every value in these tests is ASCII, so btoa is the UTF-8 base64.
    return btoa(s);
}

async function restClient(reply: (path: string) => Response): Promise<{ c: RestClient; seen: Seen[] }> {
    const seen: Seen[] = [];
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = new URL(String(input));
        // connect() probes /health and /status; only /kv calls are recorded.
        if (!url.pathname.startsWith('/kv')) {
            return new Response(JSON.stringify({ status: 'ok' }), { status: 200 });
        }
        const raw = init?.body;
        let body: unknown = raw;
        if (typeof raw === 'string' && raw.startsWith('{')) body = JSON.parse(raw);
        seen.push({ method: init?.method ?? 'GET', path: url.pathname, search: url.search, body });
        return reply(url.pathname);
    }));
    const c = new RestClient('http://qrdb.test');
    await c.connection.connect('http://qrdb.test');
    return { c, seen };
}

describe('RestClient kv options and guarded verbs', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('get sends the consistency level, and none when absent', async () => {
        const { c, seen } = await restClient(() => new Response('v', { status: 200 }));
        expect(await c.kv.get('a/b', { consistency: 'eventual' })).toBe('v');
        await c.kv.get('a/b');
        expect(seen.map((s) => `${s.method} ${s.path}${s.search}`)).toEqual([
            'GET /kv/a%2Fb?consistency=eventual',
            'GET /kv/a%2Fb',
        ]);
    });

    it('put sends the write mode, and none when absent', async () => {
        const { c, seen } = await restClient(() => new Response(null, { status: 204 }));
        await c.kv.put('k', 'v', { writeMode: 'wal_durable' });
        await c.kv.put('k', 'v');
        expect(seen.map((s) => `${s.method} ${s.path}${s.search} ${String(s.body)}`)).toEqual([
            'PUT /kv/k?write_mode=wal_durable v',
            'PUT /kv/k v',
        ]);
    });

    it('putIfAbsent posts {key, value(base64)} and returns stored', async () => {
        const { c, seen } = await restClient(() =>
            new Response(JSON.stringify({ stored: false }), { status: 200 }));
        expect(await c.kv.putIfAbsent('lock', 'owner-1')).toBe(false);
        expect(seen).toEqual([{
            method: 'POST', path: '/kv/put-if-absent', search: '',
            body: { key: 'lock', value: b64('owner-1') },
        }]);
    });

    it('compareAndSwap posts {key, expected, next} base64 and returns swapped', async () => {
        const { c, seen } = await restClient(() =>
            new Response(JSON.stringify({ swapped: true }), { status: 200 }));
        expect(await c.kv.compareAndSwap('ver', '1', '2')).toBe(true);
        expect(seen).toEqual([{
            method: 'POST', path: '/kv/compare-and-swap', search: '',
            body: { key: 'ver', expected: b64('1'), next: b64('2') },
        }]);
    });

    it('a guarded verb surfaces the server refusal', async () => {
        const { c } = await restClient(() =>
            new Response(JSON.stringify({ error: 'permission denied' }), { status: 403 }));
        await expect(c.kv.compareAndSwap('ver', '1', '2')).rejects.toThrow();
    });
});

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installKVBinding(impl: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { KVBinding: impl } } });
}

describe('WailsClient kv options and guarded verbs', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('get routes a consistency level to GetWithConsistency, else Get', async () => {
        const get = vi.fn<BindingFn>(async () => 'plain');
        const getWith = vi.fn<BindingFn>(async () => 'stale');
        installKVBinding({ Get: get, GetWithConsistency: getWith });
        const c = new WailsClient();
        expect(await c.kv.get('k', { consistency: 'strong' })).toBe('stale');
        expect(await c.kv.get('k')).toBe('plain');
        expect(getWith).toHaveBeenCalledWith('', 'k', 'strong');
        expect(get).toHaveBeenCalledWith('', 'k');
    });

    it('put routes a write mode to PutWithMode, else Put', async () => {
        const put = vi.fn<BindingFn>(async () => undefined);
        const putWith = vi.fn<BindingFn>(async () => undefined);
        installKVBinding({ Put: put, PutWithMode: putWith });
        const c = new WailsClient();
        await c.kv.put('k', 'v', { writeMode: 'batched' });
        await c.kv.put('k', 'v');
        expect(putWith).toHaveBeenCalledWith('', 'k', 'v', 'batched');
        expect(put).toHaveBeenCalledWith('', 'k', 'v');
    });

    it('putIfAbsent and compareAndSwap reach their bindings and return the answer', async () => {
        const pia = vi.fn<BindingFn>(async () => true);
        const cas = vi.fn<BindingFn>(async () => false);
        installKVBinding({ PutIfAbsent: pia, CompareAndSwap: cas });
        const c = new WailsClient();
        expect(await c.kv.putIfAbsent('lock', 'me')).toBe(true);
        expect(await c.kv.compareAndSwap('ver', '1', '2')).toBe(false);
        expect(pia).toHaveBeenCalledWith('', 'lock', 'me');
        expect(cas).toHaveBeenCalledWith('', 'ver', '1', '2');
    });

    it('propagates a binding refusal', async () => {
        installKVBinding({
            CompareAndSwap: vi.fn<BindingFn>(async () => {
                throw new Error('kv: permission denied');
            }),
        });
        await expect(new WailsClient().kv.compareAndSwap('ver', '1', '2')).rejects.toThrow('permission denied');
    });
});
