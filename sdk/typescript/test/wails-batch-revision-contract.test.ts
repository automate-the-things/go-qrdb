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
 * Desktop contract for row #1881: BatchBinding.Execute returns the Go SDK's
 * *transport.BatchResponse unconverted, so the Wails IPC JSON carries
 * `revision`, the single MVCC revision every op in the batch committed at.
 * WailsClient.batch.execute must surface it next to the decoded op
 * responses, as RestClient does (batch-revision-wire.test.ts).
 */
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

/** Installs a BatchBinding whose Execute answers `answer`. */
function installBatchBinding(answer: unknown): ReturnType<typeof vi.fn<BindingFn>> {
    const execute = vi.fn<BindingFn>(async () => answer);
    vi.stubGlobal('window', { go: { main: { BatchBinding: { Execute: execute } } } });
    return execute;
}

describe('WailsClient batch.execute revision', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('batch.execute surfaces the committed revision', async () => {
        const execute = installBatchBinding({ responses: [{ succeeded: true }], revision: 29 });

        const resp = await new WailsClient().batch.execute([{ type: 0, key: 'k', value: 'v' }]);

        expect(execute).toHaveBeenCalledTimes(1);
        expect(resp.revision).toBe(29);
        expect(resp.responses).toHaveLength(1);
        expect(resp.responses[0]?.succeeded).toBe(true);
    });

    it('a read-only batch answers revision 0', async () => {
        installBatchBinding({ responses: [{ succeeded: true }], revision: 0 });

        const resp = await new WailsClient().batch.execute([{ type: 1, key: 'k' }]);

        expect(resp.revision).toBe(0);
        expect(resp.responses).toHaveLength(1);
    });
});
