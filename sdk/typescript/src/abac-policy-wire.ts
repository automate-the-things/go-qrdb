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
 * The wire form of one page of ABAC policies. Its documents carry user keys,
 * so the page is converted here by hand and never by a key-case conversion.
 */

import { FeatureDisabledError } from './errors.js';
import type { ABACPolicy, ListABACPoliciesResponse } from './types.js';

/** One page as REST and the desktop binding return it. */
export interface ABACPolicyPageWire {
    policies?: ABACPolicy[] | null;
    next_page_token?: string;
    total?: number;
}

/**
 * Converts a page, leaving every policy document as it came. A server that
 * pages counts the tenant's policies on every page, so a list that carries
 * policies and no count came from a server without paging and is refused.
 */
export function abacPolicyPage(page: ABACPolicyPageWire | null): ListABACPoliciesResponse {
    const policies = page?.policies ?? [];
    const token = page?.next_page_token;
    const total = page?.total ?? 0;
    if (policies.length > 0 && total === 0) {
        throw new FeatureDisabledError(
            'ABAC policy paging: the server answered with an unpaged list; upgrade the server',
        );
    }
    return { policies, total, ...(token ? { nextPageToken: token } : {}) };
}
