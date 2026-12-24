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
 * Wire contract for WailsClient.admin.metrics: the call reaches
 * AdminBinding.Metrics(), which answers the Prometheus text exposition, and
 * yields the same families RestClient yields for the same text.
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';
import { RestClient } from '../src/rest.js';
import { NotImplementedError } from '../src/errors.js';
import { EXPOSITION } from './metrics-exposition.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installAdminBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { AdminBinding: binding } } });
}

describe('WailsClient admin.metrics', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('parses the binding text to the families RestClient reads from /metrics', async () => {
        const metrics = vi.fn<BindingFn>(async () => EXPOSITION);
        installAdminBinding({ Metrics: metrics });
        const fromWails = await new WailsClient().admin.metrics();
        expect(metrics).toHaveBeenCalledTimes(1);
        expect(metrics).toHaveBeenCalledWith();

        const base = 'https://localhost:63002';
        vi.stubGlobal('fetch', vi.fn(async (input: unknown) => {
            const url = String(input instanceof Request ? input.url : input);
            if (url.endsWith('/metrics')) {
                return new Response(EXPOSITION, { status: 200, headers: { 'Content-Type': 'text/plain' } });
            }
            return new Response(JSON.stringify({ status: 'ok' }), { status: 200 });
        }));
        const rest = new RestClient(base);
        await rest.connection.connect(base);
        const fromRest = await rest.admin.metrics();

        expect(fromWails.length).toBeGreaterThan(0);
        expect(fromWails.map((f) => f.name)).toContain('qrdb_requests_total');
        expect(fromWails).toEqual(fromRest);
    });

    it('surfaces a refusal from the binding, not NotImplementedError', async () => {
        installAdminBinding({
            Metrics: vi.fn<BindingFn>(async () => {
                throw new Error('transport: unsupported capability: the connected transport cannot read node metrics; connect over REST');
            }),
        });
        const err = await new WailsClient().admin.metrics().catch((e: unknown) => e);
        expect(err).toBeInstanceOf(Error);
        expect(err).not.toBeInstanceOf(NotImplementedError);
        expect((err as Error).message).toContain('cannot read node metrics');
    });
});
