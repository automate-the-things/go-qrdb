// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/**
 * Auth factor enrolment REST contract tests.
 *
 * The server reads the enrolled user from the body's `user_id` and refuses a
 * body without one with 400 (pkg/api/rest/handlers_authfactor.go). The stub
 * below refuses it the same way.
 */

import { describe, it, expect, vi, afterEach } from 'vitest';
import { AuthFactorClient, AuthFactorError } from '../src/authfactor.js';

interface CapturedRequest {
    url: string;
    method?: string;
    body: Record<string, unknown>;
}

function installEnrollServer(): CapturedRequest[] {
    const calls: CapturedRequest[] = [];
    vi.stubGlobal(
        'fetch',
        async (input: string, init?: RequestInit): Promise<Response> => {
            const body = JSON.parse(init?.body as string) as Record<string, unknown>;
            calls.push({ url: input, method: init?.method, body });
            if (!body['user_id']) {
                return new Response('{"error":"missing parameter: user_id"}', { status: 400 });
            }
            return new Response(JSON.stringify({
                enrollment_id: 'enr-1',
                factor_name: 'fido2',
                user_id: body['user_id'],
                tenant_id: body['tenant_id'],
                enrolled_at: '2026-06-01T00:00:00Z',
            }), { status: 201 });
        },
    );
    return calls;
}

describe('AuthFactorClient.enrollFactor', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('sends the subject as user_id', async () => {
        const calls = installEnrollServer();
        const client = new AuthFactorClient('https://localhost:63002');

        const enrollment = await client.enrollFactor({
            factorName: 'fido2',
            subject: 'custodian-1',
            tenantId: 'acme',
            methodParams: { rp_id: 'example.com' },
        });

        expect(calls).toEqual([{
            url: 'https://localhost:63002/v1/authfactors/fido2/enroll',
            method: 'POST',
            body: {
                factor_name: 'fido2',
                user_id: 'custodian-1',
                tenant_id: 'acme',
                method_params: { rp_id: 'example.com' },
            },
        }]);
        expect(enrollment.userId).toBe('custodian-1');
        expect(enrollment.enrollmentId).toBe('enr-1');
    });

    it('reports the refusal of an empty subject', async () => {
        installEnrollServer();
        const client = new AuthFactorClient('https://localhost:63002');

        const err = await client.enrollFactor({ factorName: 'fido2', subject: '' })
            .catch((e: unknown) => e);
        expect(err).toBeInstanceOf(AuthFactorError);
        expect((err as AuthFactorError).status).toBe(400);
    });
});
