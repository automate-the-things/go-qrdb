// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * WailsClient index.create sends every IndexCreateRequest flag to the Go
 * IndexBinding.Create in the snake_case names cmd/qrdb IndexCreateParams
 * decodes (name, field_name, unique, sparse, numeric, case_insensitive), so the
 * desktop Index Manager can create a case-insensitive index (#1882).
 */

import { describe, it, expect, vi, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

describe('WailsClient index.create flags', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    function install(): ReturnType<typeof vi.fn<BindingFn>> {
        const create = vi.fn<BindingFn>(async () => undefined);
        vi.stubGlobal('window', {
            go: { main: { IndexBinding: { Create: create } } },
        });
        return create;
    }

    it('sends case_insensitive alongside the other flags', async () => {
        const create = install();
        await new WailsClient().index.create({
            name: 'by_email',
            fieldName: 'email',
            unique: true,
            sparse: true,
            numeric: false,
            caseInsensitive: true,
        });
        expect(create).toHaveBeenCalledTimes(1);
        expect(create.mock.calls[0]?.[0]).toBe('');
        expect(create.mock.calls[0]?.[1]).toEqual({
            name: 'by_email',
            field_name: 'email',
            unique: true,
            sparse: true,
            numeric: false,
            case_insensitive: true,
        });
    });

    it('omits case_insensitive when the caller leaves it unset', async () => {
        const create = install();
        await new WailsClient().index.create({ name: 'by_email', fieldName: 'email' });
        expect(create.mock.calls[0]?.[1]).toEqual({ name: 'by_email', field_name: 'email' });
    });
});
