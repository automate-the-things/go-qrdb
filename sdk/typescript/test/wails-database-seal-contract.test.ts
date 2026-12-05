// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Contract between WailsClient.database.seal/unseal and the desktop
 * DatabaseBinding (cmd/qrdb/bindings_database.go): the database's barrier
 * is sealed and unsealed through the binding, as REST does on a server, so
 * a view needs no desktop branch.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installDatabaseBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { DatabaseBinding: binding } } });
}

describe('WailsClient database seal', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('seals the named database through the binding', async () => {
        const seal = vi.fn<BindingFn>(async () => undefined);
        installDatabaseBinding({ Seal: seal });

        await new WailsClient().database.seal('vaulted');
        expect(seal).toHaveBeenCalledWith('vaulted');
    });

    it('unseals the named database with its secret through the binding', async () => {
        const unseal = vi.fn<BindingFn>(async () => undefined);
        installDatabaseBinding({ Unseal: unseal });

        await new WailsClient().database.unseal('vaulted', 'pass-phrase');
        expect(unseal).toHaveBeenCalledWith('vaulted', 'pass-phrase');
    });

    it('propagates a refusal from the binding', async () => {
        installDatabaseBinding({
            Unseal: vi.fn<BindingFn>(async () => {
                throw new Error('barrier: wrong secret');
            }),
        });

        await expect(new WailsClient().database.unseal('vaulted', 'wrong')).rejects.toThrow('barrier: wrong secret');
    });
});
