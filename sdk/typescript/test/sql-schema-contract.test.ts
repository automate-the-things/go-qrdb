// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Contract for the SQL schema and privilege helpers on both clients. qrdb
 * serves no schema or privilege routes; every method is one or two
 * statements over POST /sql/query (REST) or SQLBinding.Execute (Wails).
 * The fixture result sets are the shapes a live qrdbd returned.
 */

import { afterEach, describe, expect, it, vi } from 'vitest';
import * as sdk from '../src/index.js';
import { RestClient, SQLGrantRequestError } from '../src/index.js';
import { SQL_PRIVILEGES, revokeStatementForGrant, sqlCell } from '../src/sql-schema.js';
import { WailsClient } from '../src/wails.js';
import type { SQLClient, SQLQueryResult } from '../src/index.js';

const tablesResult: SQLQueryResult = {
    columns: ['Tables_in_shop', 'Table_type'],
    rows: [
        { Tables_in_shop: 'kv', Table_type: 'BASE TABLE' },
        { Tables_in_shop: 'recent_orders', Table_type: 'VIEW' },
        { Tables_in_shop: 'bridge_users', Table_type: 'BASE TABLE' },
    ],
    rowCount: 3,
    duration: '1ms',
};

const columnsResult: SQLQueryResult = {
    columns: ['Field', 'Type', 'Null', 'Key', 'Default', 'Extra'],
    rows: [
        { Field: 'key', Type: 'varchar(65535)', Null: 'NO', Key: 'PRI', Default: '', Extra: '' },
        { Field: 'note', Type: 'varchar(20)', Null: 'YES', Key: '', Default: null, Extra: '' },
    ],
    rowCount: 2,
    duration: '1ms',
};

const indexResult: SQLQueryResult = {
    columns: ['Table', 'Non_unique', 'Key_name', 'Seq_in_index', 'Column_name', 'Index_type', 'Expression'],
    rows: [
        { Table: 'orders', Non_unique: 1, Key_name: 'ix_total', Seq_in_index: 2, Column_name: 'id', Index_type: 'BTREE' },
        { Table: 'orders', Non_unique: 0, Key_name: 'PRIMARY', Seq_in_index: 1, Column_name: 'id', Index_type: 'BTREE' },
        { Table: 'orders', Non_unique: 1, Key_name: 'ix_total', Seq_in_index: 1, Column_name: 'total', Index_type: 'BTREE' },
    ],
    rowCount: 3,
    duration: '1ms',
};

const grantsResult: SQLQueryResult = {
    columns: ['Grants for `bob`@`%`'],
    rows: [
        { 'Grants for `bob`@`%`': 'GRANT USAGE ON *.* TO `bob`@`%`' },
        { 'Grants for `bob`@`%`': 'GRANT SELECT (`id`, `total`) ON `shop`.`orders` TO `bob`@`%` WITH GRANT OPTION' },
    ],
    rowCount: 2,
    duration: '1ms',
};

const okResult: SQLQueryResult = { columns: ['__ok_result__'], rows: [], rowCount: 0, duration: '1ms' };

const snakeResult: SQLQueryResult = {
    columns: ['item_id'],
    rows: [{ item_id: '1' }],
    rowCount: 1,
    duration: '1ms',
};

function answer(query: string): SQLQueryResult {
    if (query.startsWith('SELECT item_id')) return snakeResult;
    if (query.startsWith('SHOW FULL TABLES')) return tablesResult;
    if (query.startsWith('SHOW COLUMNS')) return columnsResult;
    if (query.startsWith('SHOW INDEX')) return indexResult;
    if (query.startsWith('SHOW GRANTS')) return grantsResult;
    return okResult;
}

type Sent = { query: string; database: string };

async function restClient(sent: Sent[]): Promise<SQLClient> {
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const path = new URL(String(input)).pathname;
        if (path === '/health') return new Response(JSON.stringify({ status: 'ok' }), { status: 200 });
        if (path === '/sql/query') {
            const body = JSON.parse(String(init?.body)) as Sent;
            sent.push({ query: body.query, database: body.database });
            return new Response(JSON.stringify(answer(body.query)), { status: 200 });
        }
        return new Response('not found', { status: 404 });
    }));
    const c = new RestClient('http://qrdb.test');
    await c.connection.connect('http://qrdb.test');
    return c.sql;
}

async function wailsClient(sent: Sent[]): Promise<SQLClient> {
    const execute = vi.fn(async (query: string, database: string) => {
        sent.push({ query, database });
        return answer(query);
    });
    vi.stubGlobal('window', { go: { main: { SQLBinding: { Execute: execute } } } });
    return new WailsClient().sql;
}

const clients: [string, (sent: Sent[]) => Promise<SQLClient>][] = [
    ['RestClient', restClient],
    ['WailsClient', wailsClient],
];

describe.each(clients)('%s sql schema and privileges', (_name, make) => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('listTables runs SHOW FULL TABLES, drops views and sorts by name', async () => {
        const sent: Sent[] = [];
        const tables = await (await make(sent)).listTables('shop');
        expect(sent).toEqual([{ query: 'SHOW FULL TABLES FROM `shop`', database: 'shop' }]);
        expect(tables).toEqual([
            { name: 'bridge_users', type: 'BASE TABLE' },
            { name: 'kv', type: 'BASE TABLE' },
        ]);
    });

    it('query keeps its contract: row keys are camelCased as before', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        const result = await sql.query('SELECT item_id FROM `t`', 'shop');
        expect(result.rows).toEqual([{ itemId: '1' }]);
        expect(result.rows[0].item_id).toBeUndefined();
        expect(result.rowCount).toBe(1);
    });

    it('the schema helpers read SQL column names verbatim over the raw path', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        // Tables_in_shop and Table_type would be tablesInShop and tableType
        // through the public query's camelCasing.
        expect((await sql.listTables('shop')).map((t) => t.name)).toEqual(['bridge_users', 'kv']);
        expect(sqlCell({ item_id: '1' }, 'item_id')).toBe('1');
        expect(sqlCell({ itemId: '1' }, 'item_id')).toBeUndefined();
    });

    it('describeTable reads columns and groups index rows per index', async () => {
        const sent: Sent[] = [];
        const schema = await (await make(sent)).describeTable('shop', 'or`ders');
        expect(sent.map((s) => s.query)).toEqual([
            'SHOW COLUMNS FROM `or``ders` FROM `shop`',
            'SHOW INDEX FROM `or``ders` FROM `shop`',
        ]);
        expect(schema.name).toBe('or`ders');
        expect(schema.columns).toEqual([
            { name: 'key', type: 'varchar(65535)', nullable: false, key: 'PRI', default: '', extra: '' },
            { name: 'note', type: 'varchar(20)', nullable: true, key: '', default: null, extra: '' },
        ]);
        expect(schema.indexes).toEqual([
            { name: 'ix_total', unique: false, type: 'BTREE', columns: ['total', 'id'] },
            { name: 'PRIMARY', unique: true, type: 'BTREE', columns: ['id'] },
        ]);
    });

    it('showGrants returns one GRANT line per row, for an account or the caller', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        const lines = await sql.showGrants('shop', "o'brien");
        await sql.showGrants('shop');
        expect(sent.map((s) => s.query)).toEqual(["SHOW GRANTS FOR 'o''brien'@'%'", 'SHOW GRANTS']);
        // The server always reports GRANT USAGE ON *.* first; it grants nothing
        // revocable, so showGrants drops it.
        expect(lines).toEqual([
            'GRANT SELECT (`id`, `total`) ON `shop`.`orders` TO `bob`@`%` WITH GRANT OPTION',
        ]);
    });

    it('showGrants feeds revokeGrant: the documented loop does not throw on the USAGE line', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        expect(grantsResult.rows[0]['Grants for `bob`@`%`']).toBe('GRANT USAGE ON *.* TO `bob`@`%`');
        for (const line of await sql.showGrants('shop', 'bob')) await sql.revokeGrant('shop', line);
        expect(sent.map((s) => s.query)).toEqual([
            "SHOW GRANTS FOR 'bob'@'%'",
            'REVOKE SELECT (`id`, `total`), GRANT OPTION ON `shop`.`orders` FROM `bob`@`%`',
        ]);
    });

    it('grant builds a database-, table- and column-scoped GRANT', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        await sql.grant('shop', { grantee: 'carol', privileges: ['ALL PRIVILEGES'] });
        await sql.grant('shop', {
            grantee: 'bob',
            privileges: ['SELECT', 'UPDATE'],
            table: 'orders',
            columns: ['id', 'total'],
            withGrantOption: true,
        });
        expect(sent).toEqual([
            { query: "GRANT ALL PRIVILEGES ON `shop`.* TO 'carol'@'%'", database: 'shop' },
            {
                query: "GRANT SELECT (`id`, `total`), UPDATE (`id`, `total`) ON `shop`.`orders` TO 'bob'@'%' WITH GRANT OPTION",
                database: 'shop',
            },
        ]);
    });

    it('revoke builds the matching REVOKE, with GRANT OPTION when asked', async () => {
        const sent: Sent[] = [];
        await (await make(sent)).revoke('shop', {
            grantee: 'alice',
            privileges: ['SELECT', 'INSERT'],
            table: 'orders',
            withGrantOption: true,
        });
        expect(sent.map((s) => s.query)).toEqual([
            "REVOKE SELECT, INSERT, GRANT OPTION ON `shop`.`orders` FROM 'alice'@'%'",
        ]);
    });

    it('revoke keeps a table name holding " ON " as the target', async () => {
        const sent: Sent[] = [];
        await (await make(sent)).revoke('shop', {
            grantee: 'alice',
            privileges: ['SELECT'],
            table: 'sales ON hold',
            withGrantOption: true,
        });
        expect(sent.map((s) => s.query)).toEqual([
            "REVOKE SELECT, GRANT OPTION ON `shop`.`sales ON hold` FROM 'alice'@'%'",
        ]);
    });

    it('revoke sends ALL with GRANT OPTION as one REVOKE of every data privilege', async () => {
        // The parser refuses "REVOKE ALL PRIVILEGES ON ..." and any list beside
        // ALL; two statements would leave GRANT OPTION held if the second failed.
        const sent: Sent[] = [];
        const sql = await make(sent);
        await sql.revoke('shop', { grantee: 'alice', privileges: ['ALL PRIVILEGES'], withGrantOption: true });
        await sql.revoke('shop', { grantee: 'alice', privileges: ['ALL PRIVILEGES'], table: 'orders' });
        await sql.revokeGrant('shop', 'GRANT ALL PRIVILEGES ON `shop`.* TO `carol`@`%` WITH GRANT OPTION');
        expect(sent.map((s) => s.query)).toEqual([
            "REVOKE ALTER, CREATE, DELETE, DROP, INDEX, INSERT, REFERENCES, SELECT, UPDATE, GRANT OPTION ON `shop`.* FROM 'alice'@'%'",
            "REVOKE ALL ON `shop`.`orders` FROM 'alice'@'%'",
            'REVOKE ALTER, CREATE, DELETE, DROP, INDEX, INSERT, REFERENCES, SELECT, UPDATE, GRANT OPTION ON `shop`.* FROM `carol`@`%`',
        ]);
        expect(revokeStatementForGrant('GRANT ALL PRIVILEGES ON `shop`.* TO `carol`@`%` WITH GRANT OPTION')).toBe(
            'REVOKE ALTER, CREATE, DELETE, DROP, INDEX, INSERT, REFERENCES, SELECT, UPDATE, GRANT OPTION ON `shop`.* FROM `carol`@`%`',
        );
    });

    it('grant sends GRANT OPTION in a list as WITH GRANT OPTION', async () => {
        // The parser refuses "GRANT ALL PRIVILEGES, GRANT OPTION ON ...".
        const sent: Sent[] = [];
        const sql = await make(sent);
        await sql.grant('shop', { grantee: 'alice', privileges: ['ALL PRIVILEGES', 'GRANT OPTION'] });
        await sql.grant('shop', { grantee: 'alice', privileges: ['GRANT OPTION'] });
        expect(sent.map((s) => s.query)).toEqual([
            "GRANT ALL PRIVILEGES ON `shop`.* TO 'alice'@'%' WITH GRANT OPTION",
            "GRANT GRANT OPTION ON `shop`.* TO 'alice'@'%'",
        ]);
    });

    it('revoke takes GRANT OPTION alone, keeping the data privileges', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        await sql.revoke('shop', { grantee: 'alice', privileges: ['GRANT OPTION'] });
        await sql.revoke('shop', { grantee: 'alice', privileges: ['GRANT OPTION'], table: 'orders', withGrantOption: true });
        await sql.grant('shop', { grantee: 'bob', privileges: ['USAGE'] });
        expect(sent.map((s) => s.query)).toEqual([
            "REVOKE GRANT OPTION ON `shop`.* FROM 'alice'@'%'",
            "REVOKE GRANT OPTION ON `shop`.`orders` FROM 'alice'@'%'",
            "GRANT USAGE ON `shop`.* TO 'bob'@'%'",
        ]);
    });

    it('SQL_PRIVILEGES holds the twelve privilege names', () => {
        expect([...SQL_PRIVILEGES].sort()).toEqual([
            'ALL PRIVILEGES', 'ALTER', 'CREATE', 'DELETE', 'DROP', 'GRANT OPTION',
            'INDEX', 'INSERT', 'REFERENCES', 'SELECT', 'UPDATE', 'USAGE',
        ]);
    });

    it('grant and revoke refuse a column list on GRANT OPTION or USAGE', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        await expect(sql.revoke('shop', {
            grantee: 'alice', privileges: ['GRANT OPTION'], table: 'orders', columns: ['id'],
        })).rejects.toThrow('take no column list');
        await expect(sql.grant('shop', {
            grantee: 'alice', privileges: ['USAGE'], table: 'orders', columns: ['id'],
        })).rejects.toThrow(SQLGrantRequestError);
        expect(sent).toEqual([]);
    });

    it('grant and revoke refuse ALL PRIVILEGES beside another privilege', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        await expect(sql.grant('shop', { grantee: 'alice', privileges: ['ALL PRIVILEGES', 'SELECT'] }))
            .rejects.toThrow('ALL PRIVILEGES stands alone');
        await expect(sql.revoke('shop', {
            grantee: 'alice', privileges: ['USAGE', 'ALL PRIVILEGES'], table: 'orders',
        })).rejects.toThrow(SQLGrantRequestError);
        expect(sent).toEqual([]);
    });

    it('grant and revoke refuse an empty or wildcard table instead of widening to the database', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        await expect(sql.grant('shop', { grantee: 'alice', privileges: ['SELECT'], table: '' }))
            .rejects.toThrow('omit it for the whole database');
        await expect(sql.revoke('shop', { grantee: 'alice', privileges: ['SELECT'], table: ' ' }))
            .rejects.toThrow(SQLGrantRequestError);
        await expect(sql.grant('shop', { grantee: 'alice', privileges: ['SELECT'], table: '*' }))
            .rejects.toThrow(SQLGrantRequestError);
        expect(sent).toEqual([]);
    });

    it('revokeGrant refuses a line that targets another database', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        await expect(sql.revokeGrant('shop', 'GRANT SELECT ON `billing`.* TO `bob`@`%`'))
            .rejects.toThrow('names another database');
        await expect(sql.revokeGrant('shop', 'GRANT SELECT ON `shopping`.`orders` TO `bob`@`%`'))
            .rejects.toThrow(SQLGrantRequestError);
        expect(sent).toEqual([]);
    });

    it('grant and revoke refuse a column list on ALL PRIVILEGES', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        await expect(sql.grant('shop', {
            grantee: 'alice', privileges: ['ALL PRIVILEGES'], table: 'orders', columns: ['id'],
        })).rejects.toThrow('ALL PRIVILEGES takes no column list');
        await expect(sql.revoke('shop', {
            grantee: 'alice', privileges: ['ALL PRIVILEGES'], table: 'orders', columns: ['id'], withGrantOption: true,
        })).rejects.toThrow(SQLGrantRequestError);
        expect(sent).toEqual([]);
    });

    it('grant and revoke refuse an incomplete request before sending anything', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        await expect(sql.grant('shop', { grantee: ' ', privileges: ['SELECT'] })).rejects.toThrow(SQLGrantRequestError);
        await expect(sql.grant('shop', { grantee: 'bob', privileges: [] })).rejects.toThrow('at least one privilege');
        await expect(sql.revoke('shop', { grantee: 'bob', privileges: ['SELECT'], columns: ['id'] }))
            .rejects.toThrow('column privileges need a table');
        expect(sent).toEqual([]);
    });

    it('grant and revoke refuse a blank column instead of widening to the table or database', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        await expect(sql.grant('shop', { grantee: 'alice', privileges: ['SELECT'], columns: [' '] }))
            .rejects.toThrow('column names must not be blank');
        await expect(sql.grant('shop', {
            grantee: 'alice', privileges: ['SELECT'], table: 'orders', columns: ['id', ''],
        })).rejects.toThrow(SQLGrantRequestError);
        await expect(sql.revoke('shop', {
            grantee: 'alice', privileges: ['SELECT'], table: 'orders', columns: ['\t'],
        })).rejects.toThrow('column names must not be blank');
        expect(sent).toEqual([]);
    });

    it('revokeGrant turns a SHOW GRANTS line into its REVOKE', async () => {
        const sent: Sent[] = [];
        const sql = await make(sent);
        await sql.revokeGrant('shop', 'GRANT SELECT (`id`, `total`) ON `shop`.`orders` TO `bob`@`%` WITH GRANT OPTION');
        await sql.revokeGrant('shop', 'GRANT ALL PRIVILEGES ON `shop`.* TO `carol`@`%`');
        expect(sent.map((s) => s.query)).toEqual([
            'REVOKE SELECT (`id`, `total`), GRANT OPTION ON `shop`.`orders` FROM `bob`@`%`',
            'REVOKE ALL ON `shop`.* FROM `carol`@`%`',
        ]);
    });

    it('revokeGrant refuses the USAGE line, which grants nothing', async () => {
        const sent: Sent[] = [];
        await expect((await make(sent)).revokeGrant('shop', 'GRANT USAGE ON *.* TO `bob`@`%`'))
            .rejects.toThrow(SQLGrantRequestError);
        expect(sent).toEqual([]);
    });

    it('revokeGrant replays an escaped grantee as that one account', async () => {
        const sent: Sent[] = [];
        // The server renders the grantee bob`@`%`, `eve with its backticks
        // doubled; the REVOKE must name that single account.
        await (await make(sent)).revokeGrant('shop', 'GRANT SELECT ON `shop`.* TO `bob``@``%``, ``eve`@`%`');
        expect(sent.map((s) => s.query)).toEqual(['REVOKE SELECT ON `shop`.* FROM `bob``@``%``, ``eve`@`%`']);
    });

    it('revokeGrant refuses a line whose account text names several accounts', async () => {
        const sent: Sent[] = [];
        await expect((await make(sent)).revokeGrant('shop', 'GRANT SELECT ON `shop`.* TO `bob`@`%`, `eve`@`%`'))
            .rejects.toThrow(SQLGrantRequestError);
        expect(sent).toEqual([]);
    });

    it('revokeGrant rebuilds every privilege of the list, with its columns', async () => {
        const sent: Sent[] = [];
        await (await make(sent)).revokeGrant(
            'shop',
            'GRANT SELECT (`id`), UPDATE (`a``b`, `c`), INSERT ON `shop`.`orders` TO `bob`@`%` WITH GRANT OPTION',
        );
        expect(sent.map((s) => s.query)).toEqual([
            'REVOKE SELECT (`id`), UPDATE (`a``b`, `c`), INSERT, GRANT OPTION ON `shop`.`orders` FROM `bob`@`%`',
        ]);
    });

    it.each([
        ['an unsupported privilege', 'GRANT PROCESS ON `shop`.* TO `bob`@`%`'],
        ['a statement smuggled into the list', 'GRANT SELECT; DROP TABLE `orders`; SELECT ON `shop`.* TO `bob`@`%`'],
        ['a trailing token after a privilege', 'GRANT SELECT x ON `shop`.* TO `bob`@`%`'],
        ['a trailing token after a column list', 'GRANT SELECT (`id`) x ON `shop`.`orders` TO `bob`@`%`'],
        ['an unquoted column', 'GRANT SELECT (id) ON `shop`.`orders` TO `bob`@`%`'],
        ['an unclosed column list', 'GRANT SELECT (`id` ON `shop`.`orders` TO `bob`@`%`'],
        ['an empty list entry', 'GRANT SELECT, , INSERT ON `shop`.* TO `bob`@`%`'],
        ['ALL PRIVILEGES beside another privilege', 'GRANT ALL PRIVILEGES, SELECT ON `shop`.* TO `bob`@`%`'],
        ['columns on ALL PRIVILEGES', 'GRANT ALL PRIVILEGES (`id`) ON `shop`.`orders` TO `bob`@`%`'],
        ['a token after the account', 'GRANT SELECT ON `shop`.* TO `bob`@`%` x'],
        ['a token after WITH GRANT OPTION', 'GRANT SELECT ON `shop`.* TO `bob`@`%` WITH GRANT OPTION x'],
    ])('revokeGrant refuses %s', async (_what, line) => {
        const sent: Sent[] = [];
        await expect((await make(sent)).revokeGrant('shop', line)).rejects.toThrow(SQLGrantRequestError);
        expect(sent).toEqual([]);
    });

    it('revokeGrant splits at the ON outside a quoted column or table name', async () => {
        const sent: Sent[] = [];
        await (await make(sent)).revokeGrant('shop', 'GRANT SELECT (`a ON b`) ON `shop`.`sales ON hold` TO `bob`@`%`');
        expect(sent.map((s) => s.query)).toEqual(['REVOKE SELECT (`a ON b`) ON `shop`.`sales ON hold` FROM `bob`@`%`']);
    });
});

describe('package root', () => {
    it('exports the SQL client error but none of the internal statement helpers', () => {
        expect(sdk.SQLGrantRequestError).toBe(SQLGrantRequestError);
        for (const name of ['SQL_PRIVILEGES', 'grantStatement', 'revokeStatementForGrant', 'sqlCell', 'sqlSchemaMethods']) {
            expect(Object.prototype.hasOwnProperty.call(sdk, name), name).toBe(false);
        }
    });
});
