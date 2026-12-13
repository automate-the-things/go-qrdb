// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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
 * Schema browsing and privilege administration over the ad-hoc SQL query
 * capability (`POST /sql/query`, the desktop `SQLBinding.Execute`).
 *
 * qrdb serves no dedicated schema or privilege routes: the SQL engine
 * answers `SHOW FULL TABLES`, `SHOW COLUMNS`, `SHOW INDEX`, `SHOW GRANTS`,
 * `GRANT` and `REVOKE` itself (docs/sql/user.md). These helpers build those
 * statements with every identifier and account name quoted, and parse the
 * engine's result sets into typed shapes, so RestClient and WailsClient
 * share one implementation over their own `query`.
 */

import type { SQLClient } from './interfaces.js';
import { snakeToCamelKey } from './transform.js';
import type {
    SQLColumnInfo,
    SQLGrantRequest,
    SQLIndexInfo,
    SQLPrivilege,
    SQLQueryResult,
    SQLTableInfo,
} from './types.js';

/** The privileges qrdb's privilege catalog can store (docs/sql/user.md). */
export const SQL_PRIVILEGES: readonly SQLPrivilege[] = [
    'SELECT',
    'INSERT',
    'UPDATE',
    'DELETE',
    'CREATE',
    'DROP',
    'ALTER',
    'INDEX',
    'REFERENCES',
    'GRANT OPTION',
    'ALL PRIVILEGES',
    'USAGE',
];

/** Thrown when a grant or revoke request cannot be turned into a statement. */
export class SQLGrantRequestError extends Error {
    constructor(public readonly reason: string) {
        super(`invalid privilege request: ${reason}`);
        this.name = 'SQLGrantRequestError';
    }
}

/** Quotes a SQL identifier (database, table, column) with backticks. */
export function quoteIdent(name: string): string {
    return '`' + name.replace(/`/g, '``') + '`';
}

/** Quotes a SQL string literal with single quotes. */
function quoteString(value: string): string {
    return "'" + value.replace(/\\/g, '\\\\').replace(/'/g, "''") + "'";
}

/**
 * Renders a grantee as a MySQL account. qrdb accounts carry no host, so the
 * host part is always `'%'` (any other host is refused by the server).
 */
export function quoteAccount(grantee: string): string {
    return `${quoteString(grantee)}@'%'`;
}

/**
 * Reads a result-set cell by its column name. Row keys are the engine's
 * column names exactly as sent (sqlResultFromWire never renames them), so
 * `item_id` and `itemId` are two columns.
 */
export function sqlCell(row: Record<string, unknown>, column: string): unknown {
    return Object.prototype.hasOwnProperty.call(row, column) ? row[column] : undefined;
}

/**
 * Decodes a /sql/query response or SQLBinding.Execute result. Only the
 * envelope's own field names are camelCased (row_count becomes rowCount):
 * `columns` and every row's keys are SQL column names and stay verbatim,
 * since camelCasing them would merge `item_id` and `itemId` into one key.
 */
export function sqlResultFromWire(raw: unknown): SQLQueryResult {
    const out: Record<string, unknown> = {};
    if (raw !== null && typeof raw === 'object') {
        for (const [k, v] of Object.entries(raw as Record<string, unknown>)) out[snakeToCamelKey(k)] = v;
    }
    return {
        columns: Array.isArray(out.columns) ? (out.columns as string[]) : [],
        rows: Array.isArray(out.rows) ? (out.rows as Record<string, unknown>[]) : [],
        rowCount: typeof out.rowCount === 'number' ? out.rowCount : 0,
        duration: typeof out.duration === 'string' ? out.duration : '',
    };
}

function cell(row: Record<string, unknown>, ...names: string[]): string {
    for (const name of names) {
        const v = sqlCell(row, name);
        if (v !== undefined && v !== null) return String(v);
    }
    return '';
}

/** Builds the statement that lists a database's tables (views are dropped by parseTables). */
export function listTablesStatement(database: string): string {
    return `SHOW FULL TABLES FROM ${quoteIdent(database)}`;
}

/**
 * Parses SHOW FULL TABLES: the first column is `Tables_in_<db>`. Base tables
 * only: the read-only REST surface cannot enumerate views while the embedded
 * provider can, so a VIEW row is dropped on every transport and both list
 * the same tables.
 */
export function parseTables(result: SQLQueryResult): SQLTableInfo[] {
    const nameCol = result.columns.find((c) => c.toLowerCase().startsWith('tables_in_')) ?? result.columns[0];
    const typeCol = result.columns.find((c) => c.toLowerCase() === 'table_type');
    if (nameCol === undefined) return [];
    return result.rows
        .map((row) => ({
            name: cell(row, nameCol),
            type: typeCol ? cell(row, typeCol) : 'BASE TABLE',
        }))
        .filter((t) => t.name !== '' && t.type.toUpperCase() !== 'VIEW')
        .sort((a, b) => a.name.localeCompare(b.name));
}

/** Builds the statement that lists a table's columns. */
export function describeColumnsStatement(database: string, table: string): string {
    return `SHOW COLUMNS FROM ${quoteIdent(table)} FROM ${quoteIdent(database)}`;
}

/** Parses SHOW COLUMNS (Field, Type, Null, Key, Default, Extra). */
export function parseColumns(result: SQLQueryResult): SQLColumnInfo[] {
    return result.rows.map((row) => {
        const def = sqlCell(row, 'Default');
        return {
            name: cell(row, 'Field'),
            type: cell(row, 'Type'),
            nullable: cell(row, 'Null').toUpperCase() === 'YES',
            key: cell(row, 'Key'),
            default: def === undefined || def === null ? null : String(def),
            extra: cell(row, 'Extra'),
        };
    });
}

/** Builds the statement that lists a table's indexes. */
export function describeIndexesStatement(database: string, table: string): string {
    return `SHOW INDEX FROM ${quoteIdent(table)} FROM ${quoteIdent(database)}`;
}

/**
 * Parses SHOW INDEX: one row per (index, column), grouped here into one
 * entry per index with its columns in Seq_in_index order.
 */
export function parseIndexes(result: SQLQueryResult): SQLIndexInfo[] {
    const byName = new Map<string, { unique: boolean; type: string; cols: { seq: number; name: string }[] }>();
    for (const row of result.rows) {
        const name = cell(row, 'Key_name');
        if (name === '') continue;
        let entry = byName.get(name);
        if (!entry) {
            entry = {
                unique: cell(row, 'Non_unique') === '0' || cell(row, 'Non_unique') === 'false',
                type: cell(row, 'Index_type'),
                cols: [],
            };
            byName.set(name, entry);
        }
        const seq = Number(cell(row, 'Seq_in_index')) || entry.cols.length + 1;
        const column = cell(row, 'Column_name', 'Expression');
        entry.cols.push({ seq, name: column });
    }
    return [...byName.entries()].map(([name, e]) => ({
        name,
        unique: e.unique,
        type: e.type,
        columns: e.cols.sort((a, b) => a.seq - b.seq).map((c) => c.name),
    }));
}

/**
 * Builds SHOW GRANTS for one account, or for the caller when grantee is
 * empty or omitted.
 */
export function showGrantsStatement(grantee?: string): string {
    return grantee ? `SHOW GRANTS FOR ${quoteAccount(grantee)}` : 'SHOW GRANTS';
}

/**
 * Parses SHOW GRANTS: one GRANT statement per row, in its only column. The
 * server always reports `GRANT USAGE ON *.* TO ...` first; that line only
 * says the account exists and grants nothing revocable, so it is dropped and
 * every line returned can be passed to revokeGrant.
 */
export function parseGrants(result: SQLQueryResult): string[] {
    const col = result.columns[0];
    if (col === undefined) return [];
    return result.rows
        .map((row) => cell(row, col))
        .filter((line) => line !== '' && !line.startsWith('GRANT USAGE ON *.* TO '));
}

function privilegeTarget(database: string, req: SQLGrantRequest): { privs: string[]; on: string } {
    if (req.grantee.trim() === '') throw new SQLGrantRequestError('grantee is required');
    if (req.privileges.length === 0) throw new SQLGrantRequestError('at least one privilege is required');
    for (const p of req.privileges) {
        if (!SQL_PRIVILEGES.includes(p)) throw new SQLGrantRequestError(`unknown privilege ${String(p)}`);
    }
    // A blank column entry is refused, never dropped: dropping it would turn
    // a column-scoped request into a table- or database-wide grant.
    const columns = req.columns ?? [];
    for (const c of columns) {
        if (c.trim() === '') throw new SQLGrantRequestError('column names must not be blank');
    }
    // Only an omitted table means database scope: an empty name, or the
    // wildcard the server reads as database scope, is refused so it can never
    // widen a table request to every table.
    if (req.table !== undefined && (req.table.trim() === '' || req.table.trim() === '*')) {
        throw new SQLGrantRequestError('table must name a table; omit it for the whole database');
    }
    if (columns.length > 0 && req.table === undefined) {
        throw new SQLGrantRequestError('column privileges need a table');
    }
    if (columns.length > 0 && req.privileges.some((p) => p === 'GRANT OPTION' || p === 'USAGE')) {
        throw new SQLGrantRequestError('GRANT OPTION and USAGE take no column list');
    }
    // ALL PRIVILEGES covers every data privilege: beside another one it is
    // refused rather than silently widening or narrowing the request. GRANT
    // OPTION may stand beside it (sent as WITH GRANT OPTION, or as a second
    // REVOKE). It is database- or table-scoped only.
    if (req.privileges.includes('ALL PRIVILEGES')) {
        if (req.privileges.some((p) => p !== 'ALL PRIVILEGES' && p !== 'GRANT OPTION')) {
            throw new SQLGrantRequestError('ALL PRIVILEGES stands alone: list no other privilege beside it');
        }
        if (columns.length > 0) {
            throw new SQLGrantRequestError('ALL PRIVILEGES takes no column list');
        }
    }
    const colList = columns.length > 0 ? ` (${columns.map(quoteIdent).join(', ')})` : '';
    const privs = req.privileges.map((p) => p + colList);
    const on = req.table !== undefined ? `${quoteIdent(database)}.${quoteIdent(req.table)}` : `${quoteIdent(database)}.*`;
    return { privs, on };
}

/** Builds a GRANT statement scoped to database (and optionally a table and columns). */
export function grantStatement(database: string, req: SQLGrantRequest): string {
    const { privs, on } = privilegeTarget(database, req);
    // The parser refuses GRANT OPTION listed beside ALL PRIVILEGES; beside
    // data privileges it means WITH GRANT OPTION, so it is always sent as that.
    const data = privs.filter((p) => p !== 'GRANT OPTION');
    const option = req.withGrantOption || data.length < privs.length;
    if (data.length === 0) return `GRANT GRANT OPTION ON ${on} TO ${quoteAccount(req.grantee)}`;
    return `GRANT ${data.join(', ')} ON ${on} TO ${quoteAccount(req.grantee)}${option ? ' WITH GRANT OPTION' : ''}`;
}

/**
 * The REVOKE statements for req, in the order the SDK sends them. One
 * statement, except ALL PRIVILEGES with GRANT OPTION: the parser refuses
 * "REVOKE ALL PRIVILEGES ON ..." and any list beside ALL, so that is
 * "REVOKE ALL ON ..." then "REVOKE GRANT OPTION ON ...".
 */
function revokeStatements(database: string, req: SQLGrantRequest): string[] {
    // The privilege list and the target are built apart and joined once: the
    // composed text is never split again, so a quoted name holding " ON "
    // cannot move the target.
    const { privs, on } = privilegeTarget(database, req);
    // GRANT OPTION alone revokes delegation and keeps the data privileges.
    const option = req.withGrantOption || privs.includes('GRANT OPTION');
    const data = privs.filter((p) => p !== 'GRANT OPTION');
    return splitRevoke(data, option, on, quoteAccount(req.grantee));
}

/** The data privileges ALL PRIVILEGES stands for, in alphabetical order. */
const DATA_PRIVILEGES = SQL_PRIVILEGES.filter((p) => p !== 'ALL PRIVILEGES' && p !== 'GRANT OPTION' && p !== 'USAGE').sort();

/**
 * The REVOKE statement for data privileges plus, when option is set, GRANT
 * OPTION, always one statement. The parser refuses GRANT OPTION beside ALL,
 * so ALL PRIVILEGES with GRANT OPTION is sent as the nine data privileges
 * and GRANT OPTION in one REVOKE: the catalog applies it in one
 * compare-and-swap, and a failure part way can never leave the account
 * holding GRANT OPTION without its data privileges.
 */
function splitRevoke(data: string[], option: boolean, on: string, account: string): string[] {
    const tail = ` ON ${on} FROM ${account}`;
    if (data.length === 0) return [`REVOKE GRANT OPTION${tail}`];
    if (data.includes('ALL PRIVILEGES')) {
        return option ? [`REVOKE ${[...DATA_PRIVILEGES, 'GRANT OPTION'].join(', ')}${tail}`] : [`REVOKE ALL${tail}`];
    }
    if (!option) return [`REVOKE ${data.join(', ')}${tail}`];
    return [`REVOKE ${[...data, 'GRANT OPTION'].join(', ')}${tail}`];
}

/**
 * Turns one SHOW GRANTS line back into the REVOKE that removes exactly what
 * it grants, or null for a line that grants nothing revocable (MySQL's
 * `GRANT USAGE ON *.*`, which only says the account exists).
 */
export function revokeStatementForGrant(line: string): string | null {
    return revokeStatementsForGrant(line)?.join('; ') ?? null;
}

/** The REVOKE statements that remove one SHOW GRANTS line, in send order; null when the line names nothing to revoke. */
function revokeStatementsForGrant(line: string): string[] | null {
    const g = parseGrantLine(line);
    if (g === null) return null;
    const data = g.privs.length === 1 && g.privs[0] === 'USAGE' ? [] : g.privs;
    if ((data.length === 0 && !g.option) || g.on === '*.*') return null;
    return splitRevoke(data, g.option, g.on, g.account);
}

/** The privilege names a SHOW GRANTS privilege list may hold, longest first so ALL PRIVILEGES is tried before a prefix. */
const LISTED_PRIVILEGES = SQL_PRIVILEGES.filter((p) => p !== 'GRANT OPTION').sort((a, b) => b.length - a.length);

/**
 * One SHOW GRANTS line split into its privilege list, target, account and
 * grant option; null when it is not exactly that shape.
 *
 * The whole line is parsed, never searched: the privilege list must be
 * supported names, each optionally followed by a list of backtick-quoted
 * columns, and nothing may follow the account or WITH GRANT OPTION. The
 * returned privileges are rebuilt from the parsed names and columns, so the
 * REVOKE made from them holds no text the line carried beyond that.
 */
function parseGrantLine(line: string): { privs: string[]; on: string; account: string; option: boolean } | null {
    const text = line.trim();
    if (!text.startsWith('GRANT ')) return null;
    let at = 'GRANT '.length;
    const privs: string[] = [];
    for (;;) {
        const name = LISTED_PRIVILEGES.find((p) => text.startsWith(p, at));
        if (name === undefined) return null;
        at += name.length;
        let item: string = name;
        if (text.startsWith(' (', at)) {
            // Columns qualify a data privilege only; never ALL PRIVILEGES or USAGE.
            if (name === 'ALL PRIVILEGES' || name === 'USAGE') return null;
            at += ' ('.length;
            const columns: string[] = [];
            for (;;) {
                const ident = QUOTED_IDENT_AT.exec(text.slice(at));
                if (!ident) return null;
                columns.push(ident[0]);
                at += ident[0].length;
                if (text.startsWith(', ', at)) {
                    at += ', '.length;
                    continue;
                }
                if (text[at] !== ')') return null;
                at += 1;
                break;
            }
            item = `${name} (${columns.join(', ')})`;
        }
        privs.push(item);
        if (text.startsWith(', ', at)) {
            at += ', '.length;
            continue;
        }
        if (text.startsWith(' ON ', at)) {
            at += ' ON '.length;
            break;
        }
        return null;
    }
    // ALL PRIVILEGES and USAGE each stand alone in a SHOW GRANTS line.
    if (privs.length > 1 && privs.some((p) => p === 'ALL PRIVILEGES' || p === 'USAGE')) return null;
    // The account must be exactly one quoted name at host %: a line whose
    // account text would name several accounts is refused, never replayed.
    const m = GRANT_TAIL.exec(text.slice(at));
    if (!m) return null;
    return { privs, on: m[1], account: m[2], option: Boolean(m[3]) };
}

const QUOTED_IDENT = '`(?:[^`]|``)*`';
const QUOTED_IDENT_AT = new RegExp(`^${QUOTED_IDENT}`);
const GRANT_TAIL = new RegExp(
    `^((?:${QUOTED_IDENT}|\\*)\\.(?:${QUOTED_IDENT}|\\*)) TO (${QUOTED_IDENT}@\`%\`)( WITH GRANT OPTION)?$`,
);

/** The schema and privilege helpers both clients mount on their SQLClient. */
export type SQLSchemaMethods = Omit<SQLClient, 'query'>;

/**
 * Builds the helpers over a client's raw query function: one whose row keys
 * are the engine's column names verbatim (sqlResultFromWire), not the
 * camelCased keys the public `query` returns.
 */
export function sqlSchemaMethods(
    query: (sql: string, database: string) => Promise<SQLQueryResult>,
): SQLSchemaMethods {
    return {
        listTables: async (database) => parseTables(await query(listTablesStatement(database), database)),
        describeTable: async (database, table) => {
            const columns = parseColumns(await query(describeColumnsStatement(database, table), database));
            const indexes = parseIndexes(await query(describeIndexesStatement(database, table), database));
            return { name: table, columns, indexes };
        },
        showGrants: async (database, grantee) => parseGrants(await query(showGrantsStatement(grantee), database)),
        grant: async (database, req) => {
            await query(grantStatement(database, req), database);
        },
        revoke: async (database, req) => {
            for (const stmt of revokeStatements(database, req)) await query(stmt, database);
        },
        revokeGrant: async (database, grantLine) => {
            const stmts = revokeStatementsForGrant(grantLine);
            if (stmts === null) throw new SQLGrantRequestError(`nothing to revoke in "${grantLine}"`);
            // The line names its own target; it must be in database, so the
            // REVOKE runs (and is authorized) in the database it changes.
            const target = parseGrantLine(grantLine)?.on ?? '';
            if (!target.startsWith(`${quoteIdent(database)}.`)) {
                throw new SQLGrantRequestError(`"${grantLine}" names another database than ${quoteIdent(database)}`);
            }
            for (const stmt of stmts) await query(stmt, database);
        },
    };
}
