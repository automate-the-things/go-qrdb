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
 * Wire contract for client.authFactors on both clients. The REST handlers
 * under /v1/users/factors write and read user_id as a bare JSON number; the
 * desktop AuthFactorBinding tags it `,string`. Either way a Snowflake above
 * 2^53 must keep every digit, so the tests use 18446744073709551615.
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import type { Client } from '../src/interfaces.js';
import { RestClient } from '../src/rest.js';
import { WailsClient } from '../src/wails.js';

const BIG = '18446744073709551615';

interface RawCall {
    url: string;
    method: string;
    body?: string;
}

/** Stub fetch with raw response text so a big user_id is never pre-rounded. */
function installRawFetch(responseText: string | null, status = 200): RawCall[] {
    const calls: RawCall[] = [];
    vi.stubGlobal('fetch', async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
        const url = typeof input === 'string' ? input : (input as URL).toString();
        calls.push({
            url,
            method: init?.method ?? 'GET',
            ...(typeof init?.body === 'string' ? { body: init.body } : {}),
        });
        return new Response(responseText, {
            status,
            headers: { 'Content-Type': 'application/json' },
        });
    });
    return calls;
}

async function connectedRest(): Promise<RestClient> {
    installRawFetch('{"status":"ok"}');
    const client = new RestClient('https://localhost:63002');
    await client.connection.connect('https://localhost:63002');
    return client;
}

const restFactor = `{"id":"f1","user_id":${BIG},"type":"mtls","label":"laptop","credential":"AQI=","metadata":{"serial":"7"},"registered_at":"2026-12-05T00:00:00Z","created_by":"admin"}`;

const sdkFactor = {
    id: 'f1',
    userId: BIG,
    type: 'mtls',
    label: 'laptop',
    credential: 'AQI=',
    metadata: { serial: '7' },
    registeredAt: '2026-12-05T00:00:00Z',
    createdBy: 'admin',
};

describe('RestClient authFactors', () => {
    beforeEach(() => vi.unstubAllGlobals());
    afterEach(() => vi.unstubAllGlobals());

    it('is reachable through the shared Client interface', () => {
        const client: Client = new RestClient('https://localhost:63002');
        expect(typeof client.authFactors.add).toBe('function');
    });

    it('add() posts user_id as a bare number with every digit and maps the result', async () => {
        const client = await connectedRest();
        const calls = installRawFetch(`{"factor":${restFactor},"factor_set_version":4}`);
        const got = await client.authFactors.add({
            userId: BIG,
            type: 'mtls',
            label: 'laptop',
            credential: 'AQI=',
            ifNoActiveType: true,
            expectedFactorSetVersion: 3,
        });
        expect(calls[0]!.method).toBe('POST');
        expect(calls[0]!.url).toMatch(/:63002\/v1\/users\/factors$/);
        expect(calls[0]!.body).toContain(`"user_id":${BIG}`);
        expect(calls[0]!.body).toContain('"if_no_active_type":true');
        expect(calls[0]!.body).toContain('"expected_factor_set_version":3');
        expect(got).toEqual({ factor: sdkFactor, factorSetVersion: 4 });
    });

    it('add() keeps a numeric-looking metadata user_id a string', async () => {
        const client = await connectedRest();
        const calls = installRawFetch(`{"factor":${restFactor},"factor_set_version":4}`);
        await client.authFactors.add({
            userId: BIG,
            type: 'mtls',
            credential: 'AQI=',
            metadata: { user_id: '123', note: '"user_id":"9"' },
        });
        const body = calls[0]!.body!;
        expect(body).toContain(`"user_id":${BIG}`);
        expect(body).toContain('"metadata":{"user_id":"123"');
        const parsed = JSON.parse(body) as { metadata: Record<string, unknown> };
        expect(parsed.metadata).toEqual({ user_id: '123', note: '"user_id":"9"' });
    });

    it('rotate() keeps a numeric-looking metadata user_id a string', async () => {
        const client = await connectedRest();
        const calls = installRawFetch(`{"new_factor":${restFactor}}`);
        await client.authFactors.rotate({
            oldFactorId: 'f0',
            newFactor: { userId: BIG, type: 'mtls', credential: 'AQI=', metadata: { user_id: '123' } },
        });
        const body = calls[0]!.body!;
        expect(body).toContain(`"new_factor":{"user_id":${BIG},`);
        expect(body).toContain('"metadata":{"user_id":"123"}');
        expect(body).toContain('"old_factor_id":"f0"');
    });

    it('list() sends the user id unrounded and keeps it a string in each factor', async () => {
        const client = await connectedRest();
        const calls = installRawFetch(`{"factors":[${restFactor}],"total":1,"factor_set_version":4}`);
        const got = await client.authFactors.list(BIG);
        expect(calls[0]!.method).toBe('GET');
        expect(calls[0]!.url).toContain(`:63002/v1/users/factors/list?user_id=${BIG}`);
        expect(got).toEqual({ factors: [sdkFactor], total: 1, factorSetVersion: 4 });
    });

    it('get() reads one factor', async () => {
        const client = await connectedRest();
        const calls = installRawFetch(`{"factor":${restFactor}}`);
        const got = await client.authFactors.get('f1');
        expect(calls[0]!.url).toMatch(/:63002\/v1\/users\/factors\/f1$/);
        expect(got).toEqual(sdkFactor);
    });

    it('remove() revokes, sending force=true only when asked', async () => {
        const client = await connectedRest();
        let calls = installRawFetch(null, 204);
        await client.authFactors.remove('f1');
        expect(calls[0]!.method).toBe('DELETE');
        expect(calls[0]!.url).toMatch(/:63002\/v1\/users\/factors\/f1$/);

        calls = installRawFetch(null, 204);
        await client.authFactors.remove('f1', { force: true });
        expect(calls[0]!.url).toMatch(/:63002\/v1\/users\/factors\/f1\?force=true$/);
    });

    it('rotate() posts the old id and new factor and returns the replacement', async () => {
        const client = await connectedRest();
        const calls = installRawFetch(`{"new_factor":${restFactor}}`);
        const got = await client.authFactors.rotate({
            oldFactorId: 'f0',
            newFactor: { userId: BIG, type: 'mtls', credential: 'AQI=' },
        });
        expect(calls[0]!.method).toBe('POST');
        expect(calls[0]!.url).toMatch(/:63002\/v1\/users\/factors\/rotate$/);
        expect(calls[0]!.body).toContain('"old_factor_id":"f0"');
        expect(calls[0]!.body).toContain(`"user_id":${BIG}`);
        expect(got).toEqual(sdkFactor);
    });

    it('relabel() puts the label and returns the updated factor', async () => {
        const client = await connectedRest();
        const calls = installRawFetch(`{"factor":${restFactor}}`);
        const got = await client.authFactors.relabel('f1', 'laptop');
        expect(calls[0]!.method).toBe('PUT');
        expect(calls[0]!.url).toMatch(/:63002\/v1\/users\/factors\/f1\/label$/);
        expect(JSON.parse(calls[0]!.body!)).toEqual({ label: 'laptop' });
        expect(got).toEqual(sdkFactor);
    });
});

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installAuthFactorBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { AuthFactorBinding: binding } } });
}

// The binding tags user_id `,string`, so the Wails wire carries a string.
const wailsFactor = JSON.parse(restFactor.replace(`"user_id":${BIG}`, `"user_id":"${BIG}"`)) as Record<string, unknown>;

describe('WailsClient authFactors', () => {
    beforeEach(() => vi.unstubAllGlobals());
    afterEach(() => vi.unstubAllGlobals());

    it('is reachable through the shared Client interface', () => {
        installAuthFactorBinding({});
        const client: Client = new WailsClient();
        expect(typeof client.authFactors.list).toBe('function');
    });

    it('add() sends the snake_case request with user_id a string', async () => {
        const add = vi.fn<BindingFn>().mockResolvedValue({ factor: wailsFactor, factor_set_version: 4 });
        installAuthFactorBinding({ Add: add });
        const got = await new WailsClient().authFactors.add({
            userId: BIG,
            type: 'mtls',
            label: 'laptop',
            credential: 'AQI=',
            ifNoActiveType: true,
        });
        expect(add).toHaveBeenCalledWith({
            user_id: BIG,
            type: 'mtls',
            label: 'laptop',
            credential: 'AQI=',
            if_no_active_type: true,
        });
        expect(got).toEqual({ factor: sdkFactor, factorSetVersion: 4 });
    });

    it('list() passes the user id string through', async () => {
        const list = vi.fn<BindingFn>().mockResolvedValue({ factors: [wailsFactor], total: 1, factor_set_version: 4 });
        installAuthFactorBinding({ List: list });
        const got = await new WailsClient().authFactors.list(BIG);
        expect(list).toHaveBeenCalledWith(BIG);
        expect(got).toEqual({ factors: [sdkFactor], total: 1, factorSetVersion: 4 });
    });

    it('get() maps the record the binding returns', async () => {
        const get = vi.fn<BindingFn>().mockResolvedValue(wailsFactor);
        installAuthFactorBinding({ Get: get });
        expect(await new WailsClient().authFactors.get('f1')).toEqual(sdkFactor);
        expect(get).toHaveBeenCalledWith('f1');
    });

    it('remove() passes force as a boolean', async () => {
        const remove = vi.fn<BindingFn>().mockResolvedValue(undefined);
        installAuthFactorBinding({ Remove: remove });
        await new WailsClient().authFactors.remove('f1');
        await new WailsClient().authFactors.remove('f1', { force: true });
        expect(remove).toHaveBeenNthCalledWith(1, 'f1', false);
        expect(remove).toHaveBeenNthCalledWith(2, 'f1', true);
    });

    it('rotate() sends old_factor_id and new_factor and maps the replacement', async () => {
        const rotate = vi.fn<BindingFn>().mockResolvedValue(wailsFactor);
        installAuthFactorBinding({ Rotate: rotate });
        const got = await new WailsClient().authFactors.rotate({
            oldFactorId: 'f0',
            newFactor: { type: 'fido2', credential: 'AQI=' },
        });
        expect(rotate).toHaveBeenCalledWith({
            old_factor_id: 'f0',
            new_factor: { type: 'fido2', credential: 'AQI=' },
        });
        expect(got).toEqual(sdkFactor);
    });

    it('relabel() passes the id and label', async () => {
        const relabel = vi.fn<BindingFn>().mockResolvedValue(wailsFactor);
        installAuthFactorBinding({ Relabel: relabel });
        expect(await new WailsClient().authFactors.relabel('f1', 'laptop')).toEqual(sdkFactor);
        expect(relabel).toHaveBeenCalledWith('f1', 'laptop');
    });

    it('surfaces a binding refusal', async () => {
        installAuthFactorBinding({ Remove: vi.fn<BindingFn>().mockRejectedValue(new Error('last active factor')) });
        await expect(new WailsClient().authFactors.remove('f1')).rejects.toThrow(/last active factor/);
    });
});
