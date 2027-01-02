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

import type { ABACPolicy, ListABACPoliciesResponse } from './types.js';

/** One page as REST and the desktop binding return it. */
export interface ABACPolicyPageWire {
    policies?: ABACPolicy[] | null;
    next_page_token?: string;
    total?: number;
}

/** Converts a page, leaving every policy document as it came. */
export function abacPolicyPage(page: ABACPolicyPageWire | null): ListABACPoliciesResponse {
    const policies = page?.policies ?? [];
    const token = page?.next_page_token;
    return { policies, total: page?.total ?? 0, ...(token ? { nextPageToken: token } : {}) };
}
