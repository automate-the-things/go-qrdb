// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/**
 * Wire contract for WailsClient.seal.seal: the call reaches
 * SealBinding.Seal(soPin) with the Security Officer PIN, and with the empty
 * string when the caller supplies none.
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installSealBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { SealBinding: binding } } });
}

describe('WailsClient seal', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('passes the SO PIN to the binding', async () => {
        const seal = vi.fn<BindingFn>(async () => undefined);
        installSealBinding({ Seal: seal });

        await new WailsClient().seal.seal('SO123');
        expect(seal).toHaveBeenCalledWith('SO123');
    });

    it('passes the empty string without an SO PIN', async () => {
        const seal = vi.fn<BindingFn>(async () => undefined);
        installSealBinding({ Seal: seal });

        await new WailsClient().seal.seal();
        expect(seal).toHaveBeenCalledWith('');
    });

    it('propagates a refusal from the binding', async () => {
        installSealBinding({
            Seal: vi.fn<BindingFn>(async () => {
                throw new Error('pin: invalid PIN');
            }),
        });

        await expect(new WailsClient().seal.seal('wrong')).rejects.toThrow('pin: invalid PIN');
    });
});

describe('WailsClient recovery keys', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('passes threshold, policy and SO PIN to GenerateRecoveryKeys and camel-cases the result', async () => {
        const gen = vi.fn<BindingFn>(async () => ({ threshold: 2, total: 3, share_count: 3 }));
        installSealBinding({ GenerateRecoveryKeys: gen });

        const res = await new WailsClient().seal.generateRecoveryKeys({ threshold: 2, policy: 'designated', soPin: 'SO123' });
        expect(gen).toHaveBeenCalledWith(2, 'designated', 'SO123');
        expect(res).toEqual({ threshold: 2, total: 3, shareCount: 3 });
    });

    it('passes empty strings for an omitted policy and PIN', async () => {
        const gen = vi.fn<BindingFn>(async () => ({ threshold: 2, total: 2, share_count: 2 }));
        installSealBinding({ GenerateRecoveryKeys: gen });

        await new WailsClient().seal.generateRecoveryKeys({ threshold: 2 });
        expect(gen).toHaveBeenCalledWith(2, '', '');
    });

    it('propagates a refusal from GenerateRecoveryKeys', async () => {
        installSealBinding({
            GenerateRecoveryKeys: vi.fn<BindingFn>(async () => {
                throw new Error('pin: invalid PIN');
            }),
        });

        await expect(new WailsClient().seal.generateRecoveryKeys({ threshold: 2, soPin: 'wrong' })).rejects.toThrow('pin: invalid PIN');
    });

    it('maps RecoveryStatus has_keys', async () => {
        installSealBinding({ RecoveryStatus: vi.fn<BindingFn>(async () => ({ has_keys: true })) });
        await expect(new WailsClient().seal.recoveryStatus()).resolves.toEqual({ hasKeys: true });

        installSealBinding({ RecoveryStatus: vi.fn<BindingFn>(async () => ({ has_keys: false })) });
        await expect(new WailsClient().seal.recoveryStatus()).resolves.toEqual({ hasKeys: false });
    });

    it('passes the SO PIN to DeleteRecoveryKeys', async () => {
        const del = vi.fn<BindingFn>(async () => undefined);
        installSealBinding({ DeleteRecoveryKeys: del });

        await new WailsClient().seal.deleteRecoveryKeys('SO123');
        expect(del).toHaveBeenCalledWith('SO123');
    });

    it('passes an empty PIN to DeleteRecoveryKeys when none is given', async () => {
        const del = vi.fn<BindingFn>(async () => undefined);
        installSealBinding({ DeleteRecoveryKeys: del });

        await new WailsClient().seal.deleteRecoveryKeys();
        expect(del).toHaveBeenCalledWith('');
    });
});
