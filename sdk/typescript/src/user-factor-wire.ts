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
 * User auth-factor wire mapping shared by every transport. The REST
 * /v1/users/factors handlers and the desktop AuthFactorBinding both speak the
 * Go transport auth-factor types, whose JSON keys are snake_case. Credentials
 * are base64 strings, as Go writes []byte.
 *
 * user_id is a uint64 Snowflake above 2^53, so a JavaScript number cannot hold
 * it. The SDK carries it as a decimal string. The desktop binding tags it
 * `,string`, so it travels as a string there. The REST handlers write and read
 * a bare JSON number, so the REST client rewrites that one key at the text
 * level, on both sides, with {@link userIdToWireNumber} and
 * {@link parseUserIdAsString}, and never lets JSON.parse round it.
 */

import type {
    AddUserAuthFactorRequest,
    AddUserAuthFactorResult,
    RotateUserAuthFactorNew,
    RotateUserAuthFactorRequest,
    UserAuthFactor,
    UserAuthFactorCreatedBy,
    UserAuthFactorList,
    UserAuthFactorType,
} from './types.js';

/** AuthFactorRecord on the wire, with user_id as a decimal string. */
export interface UserAuthFactorWire {
    readonly id: string;
    readonly user_id: string | number;
    readonly type: string;
    readonly label?: string;
    readonly credential?: string | null;
    readonly spki_credential?: string | null;
    readonly metadata?: Readonly<Record<string, string>> | null;
    readonly registered_at: string;
    readonly last_used_at?: string | null;
    readonly revoked_at?: string | null;
    readonly created_by?: string;
}

/** AuthFactorAddResponse on the wire. */
export interface AddUserAuthFactorWireResult {
    readonly factor: UserAuthFactorWire;
    readonly factor_set_version?: number;
}

/** AuthFactorListResponse on the wire. */
export interface UserAuthFactorListWire {
    readonly factors?: readonly UserAuthFactorWire[] | null;
    readonly total?: number;
    readonly factor_set_version?: number;
}

/** AuthFactorGetResponse / AuthFactorRelabelResponse on the wire. */
export interface UserAuthFactorEnvelopeWire {
    readonly factor: UserAuthFactorWire;
}

/** AuthFactorRotateResponse on the wire. */
export interface RotateUserAuthFactorWireResult {
    readonly new_factor: UserAuthFactorWire;
}

/** Map a wire record to the SDK shape. */
export function userAuthFactorFromWire(w: UserAuthFactorWire): UserAuthFactor {
    return {
        id: w.id,
        userId: String(w.user_id),
        type: w.type as UserAuthFactorType,
        label: w.label ?? '',
        credential: w.credential ?? '',
        ...(w.spki_credential ? { spkiCredential: w.spki_credential } : {}),
        metadata: { ...(w.metadata ?? {}) },
        registeredAt: w.registered_at,
        ...(w.last_used_at ? { lastUsedAt: w.last_used_at } : {}),
        ...(w.revoked_at ? { revokedAt: w.revoked_at } : {}),
        ...(w.created_by ? { createdBy: w.created_by as UserAuthFactorCreatedBy } : {}),
    };
}

/** Map an add response to the SDK shape. */
export function addUserAuthFactorResultFromWire(w: AddUserAuthFactorWireResult): AddUserAuthFactorResult {
    return {
        factor: userAuthFactorFromWire(w.factor),
        ...(w.factor_set_version ? { factorSetVersion: w.factor_set_version } : {}),
    };
}

/** Map a list response to the SDK shape. */
export function userAuthFactorListFromWire(w: UserAuthFactorListWire): UserAuthFactorList {
    const factors = (w.factors ?? []).map(userAuthFactorFromWire);
    return {
        factors,
        total: w.total ?? factors.length,
        factorSetVersion: w.factor_set_version ?? 0,
    };
}

function addFieldsWire(req: RotateUserAuthFactorNew): Record<string, unknown> {
    const wire: Record<string, unknown> = {};
    if (req.userId !== undefined) wire['user_id'] = req.userId;
    wire['type'] = req.type;
    if (req.label !== undefined && req.label !== '') wire['label'] = req.label;
    wire['credential'] = req.credential;
    if (req.spkiCredential !== undefined && req.spkiCredential !== '') wire['spki_credential'] = req.spkiCredential;
    if (req.metadata !== undefined && Object.keys(req.metadata).length > 0) wire['metadata'] = { ...req.metadata };
    if (req.createdBy !== undefined) wire['created_by'] = req.createdBy;
    return wire;
}

/** AuthFactorAddRequest in wire form, user_id as a decimal string. */
export function addUserAuthFactorWire(req: AddUserAuthFactorRequest): Record<string, unknown> {
    const wire = addFieldsWire(req);
    if (req.ifNoActiveType === true) wire['if_no_active_type'] = true;
    if (req.expectedFactorSetVersion !== undefined) {
        wire['expected_factor_set_version'] = req.expectedFactorSetVersion;
    }
    return wire;
}

/** AuthFactorRotateRequest in wire form, user_id as a decimal string. */
export function rotateUserAuthFactorWire(req: RotateUserAuthFactorRequest): Record<string, unknown> {
    return {
        old_factor_id: req.oldFactorId,
        new_factor: addFieldsWire(req.newFactor),
    };
}

/**
 * Serialise a wire request for the REST handlers, which read user_id as a
 * bare JSON number. Only the owning user_id is written raw: the request's
 * top-level user_id (add) and new_factor.user_id (rotate). Metadata, a
 * map[string]string on the server, keeps a user_id key as a string.
 */
export function userIdToWireNumber(wire: Record<string, unknown>): string {
    const { new_factor: newFactor, ...rest } = wire;
    if (newFactor === null || typeof newFactor !== 'object') return objectWithRawUserId(wire);
    const nested = objectWithRawUserId(newFactor as Record<string, unknown>);
    const outer = objectWithRawUserId(rest);
    return outer === '{}' ? `{"new_factor":${nested}}` : `${outer.slice(0, -1)},"new_factor":${nested}}`;
}

/**
 * Serialises one object with its own top-level user_id, when it is a
 * decimal string, as a bare JSON number. Nothing below the top level is
 * touched, so free-form metadata keeps its strings verbatim.
 */
function objectWithRawUserId(obj: Record<string, unknown>): string {
    const { user_id: userId, ...rest } = obj;
    if (typeof userId !== 'string' || !/^\d+$/.test(userId)) return JSON.stringify(obj);
    const restJSON = JSON.stringify(rest);
    return restJSON === '{}' ? `{"user_id":${userId}}` : `{"user_id":${userId},${restJSON.slice(1)}`;
}

/**
 * Parse a REST response, reading every bare `"user_id":<digits>` as a
 * decimal string so a Snowflake above 2^53 keeps every digit.
 */
export function parseUserIdAsString<T>(text: string): T {
    return JSON.parse(text.replace(/"user_id":(\d+)/g, '"user_id":"$1"')) as T;
}
