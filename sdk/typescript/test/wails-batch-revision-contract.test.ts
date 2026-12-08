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
