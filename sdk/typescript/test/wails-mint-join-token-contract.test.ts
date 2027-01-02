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
 * Wire contract for WailsClient.admin.mintJoinToken and
 * admin.joinTokenMintable. The desktop binding forwards a mint to the
 * active connection only when that connection is an authenticated external
 * (remote) one; the Go AdminBinding refuses the embedded server, whose
 * transport authenticates no caller of its own
 * (docs/run-modes/architecture.md, "Trust model of an embedded node").
 * joinTokenMintable reports which case applies so the GUI
 * offers the form exactly when the mint can succeed.
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installAdminBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { AdminBinding: binding } } });
}

describe('WailsClient admin.mintJoinToken', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('forwards node id and ttl to AdminBinding.MintJoinToken and decodes the reply', async () => {
        const mintJoinToken = vi.fn<BindingFn>(async () => ({
            token: 'tok-1',
            expires_at: '2030-01-01T00:00:00Z',
        }));
        installAdminBinding({ MintJoinToken: mintJoinToken });

        const client = new WailsClient();
        const resp = await client.admin.mintJoinToken('node-1', 60);
        expect(mintJoinToken).toHaveBeenCalledWith('node-1', 60);
        expect(resp).toEqual({ token: 'tok-1', expiresAt: '2030-01-01T00:00:00Z' });
    });

    it('sends ttl 0 (server default) when no ttlSeconds is given', async () => {
        const mintJoinToken = vi.fn<BindingFn>(async () => ({ token: 't', expires_at: '' }));
        installAdminBinding({ MintJoinToken: mintJoinToken });
        await new WailsClient().admin.mintJoinToken('node-2');
        expect(mintJoinToken).toHaveBeenCalledWith('node-2', 0);
    });

    it('surfaces the binding refusal on an embedded connection', async () => {
        installAdminBinding({
            MintJoinToken: async () => {
                throw new Error('join tokens are minted only over an authenticated remote connection');
            },
        });
        await expect(new WailsClient().admin.mintJoinToken('node-3')).rejects.toThrow(
            /authenticated remote connection/,
        );
    });

    it('joinTokenMintable reports the binding capability', async () => {
        installAdminBinding({ JoinTokenMintable: async () => true });
        await expect(new WailsClient().admin.joinTokenMintable()).resolves.toBe(true);
        installAdminBinding({ JoinTokenMintable: async () => false });
        await expect(new WailsClient().admin.joinTokenMintable()).resolves.toBe(false);
    });
});
