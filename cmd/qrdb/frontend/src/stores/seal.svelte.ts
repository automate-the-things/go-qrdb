// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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
 * Seal status state store.
 *
 * Tracks whether the QRDB server's encryption barrier is sealed or unsealed,
 * the Shamir share progress during an unseal ceremony, and whether
 * background polling is active.
 */

import type { SealStatus, OfficerStatus } from '@qrdb/sdk';

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/** Shape of the reactive seal state. */
export interface SealState {
    /**
     * Whether the fields below describe the active server. False before the
     * first status read, after a profile switch, and when the server refuses
     * the caller its seal status (403): the badge and the seal sheet then
     * show the state as unknown rather than a stale or default value.
     */
    known: boolean;
    /** Whether the server's encryption barrier is currently sealed. */
    sealed: boolean;
    /** Whether the seal subsystem has been initialized (bootstrap complete). */
    initialized: boolean;
    /**
     * Active sealing strategy: "none", "passphrase", or "shamir". Empty before
     * initialization. Drives whether the unseal UI prompts for a passphrase or
     * for Shamir key shares.
     */
    strategy: string;
    /**
     * True when the node runs with seal.enabled: false: protection "none"
     * that can never be sealed or have encryption enabled in place.
     */
    sealDisabled: boolean;
    /** Number of Shamir shares provided toward the current unseal ceremony. */
    sharesProvided: number;
    /** Number of Shamir shares required to unseal (M in M-of-N). */
    sharesRequired: number;
    /** Total number of Shamir shares generated (N in M-of-N). */
    sharesTotal: number;
    /** Whether background seal status polling is active. */
    polling: boolean;
    /**
     * Registered Security Officers for the system Shamir barrier.
     * Populated by listOfficers() and refreshed after registrations.
     */
    officers: OfficerStatus[];
    /** Whether officer list is currently being fetched. */
    officersLoading: boolean;
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

/** Reactive seal state. */
export const sealStore: SealState = $state({
    known: false,
    sealed: true,
    initialized: false,
    strategy: "",
    sealDisabled: false,
    sharesProvided: 0,
    sharesRequired: 0,
    sharesTotal: 0,
    polling: false,
    officers: [],
    officersLoading: false,
});

// ---------------------------------------------------------------------------
// Mutations
// ---------------------------------------------------------------------------

/**
 * Updates the seal store from a server-provided SealStatus response.
 *
 * @param status - The seal status returned by `SealClient.status()`.
 */
export function updateSealStatus(status: SealStatus): void {
    sealStore.sealed = status.sealed;
    sealStore.strategy = status.strategy ?? "";
    sealStore.sealDisabled = status.sealDisabled === true;
    sealStore.sharesProvided = status.sharesProvided;
    sealStore.sharesRequired = status.sharesRequired;
    sealStore.sharesTotal = status.sharesTotal;

    // Trust the server's `initialized` field. The previous implementation
    // derived it from `sharesTotal > 0`, which falsely classified passphrase-
    // and none-mode barriers as "not initialized" because those modes have no
    // Shamir shares.
    sealStore.initialized = status.initialized;
    sealStore.known = true;
}

/**
 * Forgets the seal snapshot: called when the active profile changes and when
 * the active server refuses the caller its seal status, so no server's state
 * is ever shown for another one (#2331). The officer list belongs to the
 * server too and is dropped with it.
 */
export function clearSealStatus(): void {
    sealStore.known = false;
    sealStore.sealed = true;
    sealStore.initialized = false;
    sealStore.strategy = "";
    sealStore.sealDisabled = false;
    sealStore.sharesProvided = 0;
    sealStore.sharesRequired = 0;
    sealStore.sharesTotal = 0;
    sealStore.officers = [];
}

/**
 * Replaces the officer list in the store with the latest server response.
 *
 * @param officers - Officer status records returned by listOfficers() or
 *   officerClaimStatus().
 */
export function updateOfficers(officers: OfficerStatus[]): void {
    sealStore.officers = officers;
}

/**
 * Sets the officer loading flag. Used to drive spinner state in the
 * Security Officers panel while a fetch is in flight.
 *
 * @param loading - true while the fetch is outstanding, false on completion.
 */
export function setOfficersLoading(loading: boolean): void {
    sealStore.officersLoading = loading;
}
