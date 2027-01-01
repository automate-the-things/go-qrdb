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
 * GET /v1/audit/replicated/verify answers with audit.ChainContinuityReport,
 * a Go struct without JSON tags: its wire keys are the Go field names
 * (Verified, Reason, Records, Head, Low, Genesis). The REST client decodes
 * them into ChainContinuityResult.
 */

import { afterEach, describe, expect, it, vi } from 'vitest';
import { RestClient } from '../src/index.js';

function stubServer(body: unknown, seen: string[]): void {
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(String(input));
        if (url.pathname === '/health') {
            return new Response(JSON.stringify({ status: 'ok' }), { status: 200 });
        }
        if (url.pathname === '/v1/audit/replicated/verify') {
            seen.push(url.search);
            return new Response(JSON.stringify(body), {
                status: 200,
                headers: { 'Content-Type': 'application/json' },
            });
        }
        return new Response('not found', { status: 404 });
    }));
}

async function connected(): Promise<RestClient> {
    const c = new RestClient('http://qrdb.test');
    await c.connection.connect('http://qrdb.test');
    return c;
}

describe('REST replicated audit verify wire shape', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('decodes a verified report from its Go field names', async () => {
        const seen: string[] = [];
        stubServer({ Verified: true, Reason: '', Records: 4, Head: 9, Low: 6, Genesis: false }, seen);
        const c = await connected();
        const r = await c.audit.verifyReplicatedChain('acme');
        expect(r).toEqual({ verified: true, records: 4, head: 9, low: 6, genesis: false });
        expect(seen).toEqual(['?tenant_id=acme']);
    });

    it('decodes a broken chain with its reason', async () => {
        stubServer({ Verified: false, Reason: 'digest mismatch at 3', Records: 3, Head: 3, Low: 1, Genesis: true }, []);
        const c = await connected();
        const r = await c.audit.verifyReplicatedChain();
        expect(r).toEqual({
            verified: false,
            reason: 'digest mismatch at 3',
            records: 3,
            head: 3,
            low: 1,
            genesis: true,
        });
    });
});
