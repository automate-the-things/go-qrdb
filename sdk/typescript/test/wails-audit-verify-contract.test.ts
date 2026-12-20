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
 * Wire contract for WailsClient.audit.verifyChain and
 * audit.verifyReplicatedChain (#1889): the calls reach
 * AuditBinding.VerifyChain() and AuditBinding.VerifyReplicatedChain(tenant),
 * and answer the same AuditVerifyResult / ChainContinuityResult shape the
 * REST client does.
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installAuditBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { AuditBinding: binding } } });
}

describe('WailsClient audit verify', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('verifyChain calls AuditBinding.VerifyChain and returns its result', async () => {
        const result = {
            verified: true,
            files: 2,
            records: 7,
            order: ['audit.log', 'audit-1.log'],
            genesis: true,
            handoff: 'ab12',
        };
        const verify = vi.fn<BindingFn>(async () => result);
        installAuditBinding({ VerifyChain: verify });

        const got = await new WailsClient().audit.verifyChain();
        expect(verify).toHaveBeenCalledWith();
        expect(got).toEqual(result);
    });

    it('verifyChain returns a tamper verdict, not an error', async () => {
        installAuditBinding({
            VerifyChain: vi.fn<BindingFn>(async () => ({
                verified: false,
                reason: 'hash mismatch at record 3',
                files: 1,
                records: 3,
                genesis: true,
            })),
        });

        const got = await new WailsClient().audit.verifyChain();
        expect(got.verified).toBe(false);
        expect(got.reason).toBe('hash mismatch at record 3');
    });

    it('verifyReplicatedChain passes the tenant and normalises the result', async () => {
        const verify = vi.fn<BindingFn>(async () => ({
            verified: true,
            records: 5,
            head: 9,
            low: 5,
            genesis: false,
        }));
        installAuditBinding({ VerifyReplicatedChain: verify });

        const got = await new WailsClient().audit.verifyReplicatedChain('tenant-a');
        expect(verify).toHaveBeenCalledWith('tenant-a');
        expect(got).toEqual({ verified: true, records: 5, head: 9, low: 5, genesis: false });
    });

    it('verifyReplicatedChain passes the empty string without a tenant', async () => {
        const verify = vi.fn<BindingFn>(async () => ({ verified: true }));
        installAuditBinding({ VerifyReplicatedChain: verify });

        const got = await new WailsClient().audit.verifyReplicatedChain();
        expect(verify).toHaveBeenCalledWith('');
        expect(got).toEqual({ verified: true, records: 0, head: 0, low: 0, genesis: false });
    });

    it('verifyReplicatedChain keeps the break reason', async () => {
        installAuditBinding({
            VerifyReplicatedChain: vi.fn<BindingFn>(async () => ({
                verified: false,
                reason: 'gap at seq 4',
                records: 3,
                head: 6,
                low: 1,
                genesis: true,
            })),
        });

        const got = await new WailsClient().audit.verifyReplicatedChain('t');
        expect(got).toEqual({
            verified: false,
            reason: 'gap at seq 4',
            records: 3,
            head: 6,
            low: 1,
            genesis: true,
        });
    });

    it('propagates a refusal from the binding', async () => {
        installAuditBinding({
            VerifyChain: vi.fn<BindingFn>(async () => {
                throw new Error('qrdb: audit: no audit client available on the active connection');
            }),
        });

        await expect(new WailsClient().audit.verifyChain()).rejects.toThrow('no audit client available');
    });
});
