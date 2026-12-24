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

// The Wails runtime rejects a Go method's error as its message string. The
// WailsClient must hand callers an Error carrying that message.

import { describe, it, expect, vi, afterEach } from 'vitest';
import { WailsClient, toError } from '../src/wails.js';

function installUserBinding(get: (id: string) => Promise<unknown>): void {
    vi.stubGlobal('window', { go: { main: { UserBinding: { Get: get } } } });
}

describe('WailsClient binding rejections', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('turns a string rejection into an Error with that message', async () => {
        installUserBinding(() => Promise.reject('user not found'));
        const client = new WailsClient();
        const err = await client.users.get('u1').then(
            () => null,
            (e: unknown) => e,
        );
        expect(err).toBeInstanceOf(Error);
        expect((err as Error).message).toBe('user not found');
    });

    it('passes an Error rejection through unchanged', async () => {
        const original = new Error('permission denied');
        installUserBinding(() => Promise.reject(original));
        const client = new WailsClient();
        await expect(client.users.get('u1')).rejects.toBe(original);
    });

    it('normalizes non-string, non-Error rejections', () => {
        expect(toError({ message: 'boom' }).message).toBe('boom');
        expect(toError(42).message).toBe('42');
    });
});
