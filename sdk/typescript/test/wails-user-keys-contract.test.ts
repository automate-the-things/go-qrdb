// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Names a user chose cross the Wails transport unchanged, as they do over
 * REST: the fields of a document in both directions, the keys of a KV scan
 * and the column names of a SQL row. The envelope around a document is still
 * converted.
 */

import { afterEach, describe, expect, it, vi } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installBinding(name: string, methods: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { [name]: methods } } });
}

afterEach(() => {
    vi.unstubAllGlobals();
});

describe('WailsClient collection documents', () => {
    const written = {
        firstName: 1,
        nested: { lastName: 2 },
        list: [{ itemName: 3, snake_name: 4 }],
        document: { innerName: 5 },
    };
    const stored = {
        first_name: 'Ada',
        nested: { last_name: 'Lovelace', camelName: 1 },
        list: [{ item_name: 2 }],
        document: { inner_name: 3 },
    };

    it('insert and update send the document fields as written', async () => {
        const insert = vi.fn<BindingFn>(async () => ({ id: '7' }));
        const update = vi.fn<BindingFn>(async () => undefined);
        installBinding('CollectionBinding', { InsertDocument: insert, UpdateDocument: update });
        const c = new WailsClient().collection;

        const inserted = await c.insertDocument({ database: 'app', collection: 'users', document: written });
        await c.updateDocument({ database: 'app', collection: 'users', id: '7', document: written });

        expect(inserted).toEqual({ id: '7' });
        expect(insert.mock.calls).toEqual([[{ database: 'app', collection: 'users', document: written }]]);
        expect(update.mock.calls).toEqual([[{ database: 'app', collection: 'users', id: '7', document: written }]]);
    });

    it('get and list return the document fields as stored', async () => {
        const doc = { id: '7', document: stored };
        installBinding('CollectionBinding', {
            GetDocument: async () => doc,
            ListDocuments: async () => ({ documents: [doc], total_count: 1 }),
        });
        const c = new WailsClient().collection;

        expect(await c.getDocument('app', 'users', '7')).toEqual(doc);
        const page = await c.listDocuments({ database: 'app', collection: 'users' });
        expect(page.documents).toEqual([doc]);
    });

    it('the envelope around the documents is still converted', async () => {
        const list = vi.fn<BindingFn>(async () => ({
            documents: [{ id: '7', document: stored }],
            next_page_token: 'tok',
            total_count: 2,
        }));
        installBinding('CollectionBinding', { ListDocuments: list });
        const req = { database: 'app', collection: 'users', pageSize: 1 };

        const page = await new WailsClient().collection.listDocuments(req);

        expect(list.mock.calls).toEqual([[{ database: 'app', collection: 'users', page_size: 1 }]]);
        expect(page).toEqual({
            documents: [{ id: '7', document: stored }],
            nextPageToken: 'tok',
            totalCount: 2,
        });
    });
});

describe('WailsClient answers keyed by user data', () => {
    it('kv.scan returns each key as stored', async () => {
        const entries = { user_1: 'v', a_b: '1', aB: '2' };
        installBinding('KVBinding', { Scan: async () => entries });

        expect(await new WailsClient().kv.scan('')).toEqual(entries);
    });

    it('sql.query names each row value by its column', async () => {
        const result = {
            columns: ['created_at', 'userName'],
            rows: [{ created_at: 'x', userName: 'y' }],
            rowCount: 1,
            duration: '1ms',
        };
        installBinding('SQLBinding', { Execute: async () => result });

        const got = await new WailsClient().sql.query('SELECT created_at, userName FROM t', 'app');

        expect(got).toEqual(result);
        expect(got.columns.map((c) => got.rows[0]?.[c])).toEqual(['x', 'y']);
    });

    it('a refused scan or query still rejects with an Error', async () => {
        const refuse: BindingFn = () => Promise.reject('not connected');
        installBinding('KVBinding', { Scan: refuse });
        await expect(new WailsClient().kv.scan('')).rejects.toThrow(Error);
        installBinding('SQLBinding', { Execute: refuse });
        await expect(new WailsClient().sql.query('SELECT 1', 'app')).rejects.toThrow(Error);
    });
});
