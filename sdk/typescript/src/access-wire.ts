/**
 * Wire shapes of the access operations both transports share: the REST
 * routes and the desktop (Wails) bindings send the same snake_case records,
 * so one mapping serves both.
 *
 * @packageDocumentation
 */

import type { DelegationPolicy, UserAuthFactor } from './types.js';

/** An auth factor record as the server sends it (user_id as a string). */
export interface WireUserAuthFactor {
    id: string;
    /** The REST client quotes the JSON number first; the desktop sends a string. */
    user_id: string;
    type: string;
    label?: string;
    credential: string;
    spki_credential?: string;
    metadata?: Record<string, string>;
    registered_at: string;
    last_used_at?: string;
    revoked_at?: string;
    created_by?: string;
}

/** Maps a factor record to the SDK shape, metadata keys unchanged. */
export function fromWireUserFactor(w: WireUserAuthFactor): UserAuthFactor {
    const f: UserAuthFactor = {
        id: w.id,
        userId: w.user_id,
        type: w.type,
        credential: w.credential,
        registeredAt: w.registered_at,
    };
    if (w.label !== undefined) f.label = w.label;
    if (w.spki_credential !== undefined) f.spkiCredential = w.spki_credential;
    if (w.metadata !== undefined) f.metadata = w.metadata;
    if (w.last_used_at !== undefined) f.lastUsedAt = w.last_used_at;
    if (w.revoked_at !== undefined) f.revokedAt = w.revoked_at;
    if (w.created_by !== undefined) f.createdBy = w.created_by;
    return f;
}

/** The uint64 user ID digits, refused when not a plain decimal number. */
export function factorUserId(userId: string): string {
    if (!/^(0|[1-9][0-9]{0,19})$/.test(userId)) {
        throw new Error(`user ID ${JSON.stringify(userId)} is not a decimal number`);
    }
    return userId;
}

/** A delegation policy as the server sends it. */
export interface WireDelegationPolicy {
    tenantID: string;
    principal: string;
    scope?: string[] | null;
    ttl: string;
}

export function fromWireDelegationPolicy(w: WireDelegationPolicy): DelegationPolicy {
    return { tenantId: w.tenantID, principal: w.principal, scope: w.scope ?? [], ttl: w.ttl };
}
