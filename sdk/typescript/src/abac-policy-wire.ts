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
