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
 * Connection manager state store.
 *
 * Manages the lifecycle of saved connection profiles and their runtime
 * connection states. Provides mutations for loading, connecting,
 * disconnecting, deleting, and activating profiles.
 *
 * Profile persistence is pluggable: desktop mode delegates to the Wails
 * ConnectionManagerBinding, web mode uses localStorage so that the browser
 * tab can manage multiple qrdbd servers without any desktop dependency.
 */

import type { Client } from "@qrdb/sdk";
import { isDesktop, TransportError } from "@qrdb/sdk";
import { isEmbeddingServiceAbsent } from "../lib/embeddingService.ts";
import { resetSealStatus } from "./seal.svelte.ts";

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/** Raft cluster discovery configuration for an embedded server. */
export interface EmbeddedRaftConfig {
    /** Discovery mechanism: multicast, DNS SRV, or static peer list. */
    discovery?: string;
    /** Shared secret used for multicast peer discovery. */
    multicastSecret?: string;
    /** DNS domain used for SRV record-based discovery. */
    dnsDomain?: string;
    /** Explicit peer addresses used for static discovery. */
    peers?: string[];
}

/** Encryption barrier configuration for an embedded server. */
export interface EmbeddedSealConfig {
    /** Barrier mode: none, passphrase, or shamir. */
    mode?: string;
    /** Passphrase used when mode === 'passphrase'. */
    passphrase?: string;
    /** Minimum shares required to unseal when mode === 'shamir'. */
    sharesRequired?: number;
    /** Total shares generated when mode === 'shamir'. */
    sharesTotal?: number;
}

/** Server-level configuration for an embedded QRDB instance. */
export interface EmbeddedConfig {
    /** Root data directory for all server data. */
    dataDir?: string;
    /** Whether multi-node Raft consensus is enabled on this server. */
    raftEnabled?: boolean;
    /** Raft cluster discovery configuration (present when raftEnabled). */
    raftConfig?: EmbeddedRaftConfig;
    /** Encryption barrier bootstrap configuration. */
    sealConfig?: EmbeddedSealConfig;
}

/** Configuration for an externally-hosted QRDB server. */
export interface ExternalConnectionConfig {
    /** Transport protocol identifier. */
    transport: string;
    /** Server address or socket path. */
    address: string;
    /** Optional PEM file path for the CA certificate. */
    caFile?: string;
    /** Optional PEM file path for the client certificate. */
    certFile?: string;
    /** Optional PEM file path for the client private key. */
    keyFile?: string;
}

/** A saved connection profile describing how to reach a QRDB instance. */
export interface ConnectionProfile {
    /** Unique identifier for this profile. */
    id: string;
    /** Human-readable name shown in the UI. */
    name: string;
    /** Whether this profile targets an embedded or external server. */
    type: 'embedded' | 'external';
    /** Embedded server configuration (present when type === 'embedded'). */
    embedded?: EmbeddedConfig;
    /** External server configuration (present when type === 'external'). */
    external?: ExternalConnectionConfig;
    /** Server topology mode recorded at connection time. */
    serverMode?: 'standalone' | 'raft';
    /** Number of nodes in the cluster (only meaningful when serverMode === 'raft'). */
    clusterNodeCount?: number;
    /** ISO 8601 creation timestamp. */
    createdAt: string;
    /** ISO 8601 timestamp of the most recent successful connection, if any. */
    lastUsed?: string;
    /**
     * When true this profile was auto-created by the application and must not
     * be deleted by the user. The delete UI must check this flag before
     * allowing removal.
     */
    builtin?: boolean;
}

/** The runtime connection state for a single profile. */
export interface ConnectionState {
    /** The profile this state belongs to. */
    profileId: string;
    /** Current lifecycle status. */
    status: 'disconnected' | 'connecting' | 'needs-init' | 'sealed' | 'connected' | 'error';
    /** Human-readable error message when status === 'error'. */
    error?: string;
    /** Whether this profile targets an embedded server. */
    isEmbedded: boolean;
}

/** Shape of the reactive connection manager state. */
export interface ConnManagerState {
    /** All saved connection profiles. */
    profiles: ConnectionProfile[];
    /** Runtime connection state keyed by profile ID. */
    states: Map<string, ConnectionState>;
    /** ID of the currently active profile, or empty string if none. */
    activeProfileId: string;
    /** Whether an embedded server can be created on this platform. */
    embeddedAvailable: boolean;
    /** Whether the initial profile list is being loaded. */
    loading: boolean;
    /** Server mode of the currently active profile. */
    activeServerMode: 'standalone' | 'raft' | '';
    /** Number of cluster nodes for the currently active profile. */
    activeClusterNodeCount: number;
    /**
     * Per profile, the admin views whose own read route the server refused
     * the caller (403) at connect time; those views are not offered. Kept in
     * memory only: a different credential on the next load is probed afresh.
     */
    refusedAdminViews: Record<string, string[]>;
}

// ---------------------------------------------------------------------------
// Profile persistence adapters
// ---------------------------------------------------------------------------

/**
 * Pluggable persistence contract for connection profiles.
 *
 * Two implementations are provided: WailsProfilePersistence for the desktop
 * app (delegates to Wails IPC bindings) and LocalStoragePersistence for web
 * mode (persists to localStorage so one browser tab can manage multiple
 * qrdbd servers).
 */
interface ProfilePersistence {
    /** Returns all saved profiles. */
    load(client: Client): Promise<ConnectionProfile[]>;
    /** Persists the current profile list. Replaces any previous snapshot. */
    save(client: Client, profiles: ConnectionProfile[]): Promise<void>;
}

/** localStorage key used to store web-mode profiles. */
const WEB_PROFILES_KEY = 'qrdb:profiles:v1';

/** localStorage key used to store the active profile ID in web mode. */
const WEB_ACTIVE_KEY = 'qrdb:active-profile:v1';

/**
 * LocalStoragePersistence persists connection profiles to localStorage.
 *
 * Used in web (browser) mode where the Wails ConnectionManagerBinding is not
 * available. Profiles survive page reloads but are scoped to the browser
 * origin, which is appropriate for a web UI served by qrdbd.
 */
const localStoragePersistence: ProfilePersistence = {
    async load(_client: Client): Promise<ConnectionProfile[]> {
        const raw = localStorage.getItem(WEB_PROFILES_KEY);
        if (raw === null) return [];
        try {
            return JSON.parse(raw) as ConnectionProfile[];
        } catch {
            return [];
        }
    },

    async save(_client: Client, profiles: ConnectionProfile[]): Promise<void> {
        localStorage.setItem(WEB_PROFILES_KEY, JSON.stringify(profiles));
    },
};

/**
 * WailsProfilePersistence delegates to the Wails ConnectionManagerBinding.
 *
 * Used in desktop mode where the native IPC layer provides profile storage in
 * the user's config directory.
 */
const wailsProfilePersistence: ProfilePersistence = {
    async load(client: Client): Promise<ConnectionProfile[]> {
        const profiles = await client.connectionManager.listProfiles();
        return profiles as unknown as ConnectionProfile[];
    },

    async save(_client: Client, _profiles: ConnectionProfile[]): Promise<void> {
        // Desktop profiles are saved individually through client.connectionManager
        // when a new connection is established. This adapter is only responsible
        // for loading the initial list; saves happen via saveProfile in the SDK.
    },
};

/** The active persistence adapter, chosen once at module load time. */
const persistence: ProfilePersistence = isDesktop()
    ? wailsProfilePersistence
    : localStoragePersistence;

// ---------------------------------------------------------------------------
// Web-mode helpers
// ---------------------------------------------------------------------------

/**
 * Returns the built-in "This Server" profile that web mode auto-registers
 * for the qrdbd instance serving the current browser origin.
 */
function builtinWebProfile(): ConnectionProfile {
    return {
        id: 'self',
        name: 'This Server',
        type: 'external',
        external: {
            transport: 'rest',
            address: window.location.origin,
        },
        builtin: true,
        createdAt: new Date().toISOString(),
    };
}

/**
 * Returns the active profile ID persisted in localStorage, or '' if none.
 */
function webGetActiveProfileId(): string {
    return localStorage.getItem(WEB_ACTIVE_KEY) ?? '';
}

/**
 * Persists the active profile ID to localStorage.
 */
function webSetActiveProfileId(id: string): void {
    localStorage.setItem(WEB_ACTIVE_KEY, id);
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

/** Reactive connection manager state. */
export const connManagerStore: ConnManagerState = $state({
    profiles: [] as ConnectionProfile[],
    states: new Map<string, ConnectionState>(),
    activeProfileId: '',
    embeddedAvailable: false,
    loading: true,
    activeServerMode: '',
    activeClusterNodeCount: 0,
    refusedAdminViews: {},
});

// ---------------------------------------------------------------------------
// Mutations
// ---------------------------------------------------------------------------

/**
 * Loads all saved profiles and resolves their current connection states.
 *
 * In desktop mode delegates to the Wails ConnectionManagerBinding. In web
 * mode loads from localStorage and auto-registers the "This Server" built-in
 * profile for the hosting qrdbd origin if it is not already present. After
 * loading, the store's loading flag is cleared.
 *
 * @param client - The SDK client singleton.
 */
export async function loadProfiles(client: Client): Promise<void> {
    connManagerStore.loading = true;
    try {
        if (isDesktop()) {
            await loadDesktopProfiles(client);
        } else {
            await loadWebProfiles(client);
        }
    } finally {
        connManagerStore.loading = false;
    }
}

async function loadDesktopProfiles(client: Client): Promise<void> {
    const [profiles, embeddedAvailable, activeId] = await Promise.all([
        persistence.load(client),
        client.connectionManager.isEmbeddedAvailable(),
        client.connectionManager.getActiveProfileId(),
    ]);

    connManagerStore.profiles = profiles;
    connManagerStore.embeddedAvailable = embeddedAvailable;
    connManagerStore.activeProfileId = activeId;

    // Fetch current connection state for each profile.
    const stateEntries = await Promise.all(
        profiles.map(async (p) => {
            const state = await client.connectionManager.getState(p.id);
            return [p.id, state] as const;
        }),
    );

    const stateMap = new Map<string, ConnectionState>();
    for (const [id, state] of stateEntries) {
        if (state !== null) {
            stateMap.set(id, state as unknown as ConnectionState);
        }
    }
    connManagerStore.states = stateMap;

    // Populate active server mode from the active profile if present.
    if (activeId !== '') {
        const activeProfile = profiles.find((p) => p.id === activeId);
        if (activeProfile !== undefined) {
            connManagerStore.activeServerMode = activeProfile.serverMode ?? '';
            connManagerStore.activeClusterNodeCount = activeProfile.clusterNodeCount ?? 0;
        }
        if (stateMap.get(activeId)?.status === 'connected') applyDesktopViewProbes(client, activeId);
    }
}

async function loadWebProfiles(client: Client): Promise<void> {
    let profiles = await persistence.load(client);

    // Auto-register the built-in "This Server" profile for the hosting origin
    // if it is not already present in localStorage.
    const hasSelf = profiles.some((p) => p.id === 'self');
    if (!hasSelf) {
        const self = builtinWebProfile();
        profiles = [self, ...profiles];
        await persistence.save(client, profiles);
    }

    connManagerStore.profiles = profiles;
    // Embedded server creation is not available in web (browser) mode.
    connManagerStore.embeddedAvailable = false;

    // Determine the active profile from localStorage. Default to 'self' when
    // no active profile has been persisted yet.
    let activeId = webGetActiveProfileId();
    if (activeId === '' || !profiles.some((p) => p.id === activeId)) {
        activeId = 'self';
        webSetActiveProfileId(activeId);
    }
    connManagerStore.activeProfileId = activeId;

    // App.initialize connected to webStartupTarget(); retarget in case the
    // saved active profile was missing and fell back to 'self'.
    const active = profiles.find((p) => p.id === activeId);
    if (active !== undefined) {
        await retargetWebClient(client, active);
    }

    // Resolve connection state for each profile by probing the server.
    // The active profile (self) connects via the REST client that was already
    // initialised before loadProfiles was called. Non-active external profiles
    // are shown as disconnected until the user explicitly connects them.
    const stateMap = new Map<string, ConnectionState>();
    for (const profile of profiles) {
        if (profile.id === activeId) {
            // Probe the active profile by checking the seal status.
            const state = await resolveWebConnectionState(client, profile);
            stateMap.set(profile.id, state);
        } else {
            stateMap.set(profile.id, {
                profileId: profile.id,
                status: 'disconnected',
                isEmbedded: false,
            });
        }
    }
    connManagerStore.states = stateMap;

    // Populate active server mode.
    const activeProfile = profiles.find((p) => p.id === activeId);
    if (activeProfile !== undefined) {
        connManagerStore.activeServerMode = activeProfile.serverMode ?? '';
        connManagerStore.activeClusterNodeCount = activeProfile.clusterNodeCount ?? 0;
    }

    // When the active server is reachable, probe its live topology so the UI
    // exposes Raft cluster surfaces for multi-node deployments (the built-in
    // web profile carries no recorded topology). Skipped while sealed /
    // needs-init: the topology endpoint is unavailable until the server is
    // fully booted.
    if (stateMap.get(activeId)?.status === 'connected') {
        await applyWebServerMode(client, activeId);
    }
}

/**
 * The views the settled admin-view probes take from the caller, on the web
 * and the desktop alike: a refusal (401/403) hides the view; an absent
 * embedding service keeps its page (which says so) but grants nothing (see
 * hasAdminViews); any other error keeps the view, so it shows its own error,
 * but grants nothing either (see erroredView).
 */
function refusedViewsOf(
    probes: ReadonlyArray<readonly [string, unknown]>,
    results: ReadonlyArray<PromiseSettledResult<unknown>>,
): string[] {
    const refused: string[] = [];
    results.forEach((r, i) => {
        if (r.status !== 'rejected') return;
        const view = probes[i]![0];
        if (isRefused(r.reason)) refused.push(view);
        else if (view === 'embeddings' && isEmbeddingServiceAbsent(r.reason)) refused.push(absentView(view));
        // Any other error keeps the view too, and grants nothing either: a
        // route that failed (a shard not ready yet after boot, say) proved
        // no permission.
        else refused.push(erroredView(view));
    });
    return refused;
}

/**
 * Probes the server's cluster topology to decide whether the web UI should
 * expose Raft cluster surfaces (the Cluster / Topology nav entries and the
 * database-wizard replication-factor selection).
 *
 * Desktop profiles record their topology at creation time (the setup wizard's
 * standalone/clustered choice). The built-in web "This Server" profile has no
 * such record, so without this probe a browser connected to a real multi-node
 * cluster would always present the standalone UI. We derive the mode from the
 * live topology: a server whose topology loads with at least one replica is
 * "raft", so a single-node Raft server still exposes the Cluster surfaces
 * (minting its first join token is how it grows). Only a server with no
 * readable topology (a minimal embeddable server, forbidden or unreachable)
 * resolves to "standalone". The database wizard keys its multi-node steps on
 * the node count, not on this mode (see isMultiNodeServer).
 *
 * @returns The detected mode and the distinct cluster node count (0 when the
 *   topology could not be read).
 */
async function detectWebServerMode(
    client: Client,
): Promise<{ serverMode: 'standalone' | 'raft'; nodeCount: number; topologyRefused: boolean; refusedViews: Promise<string[]> }> {
    let serverMode: 'standalone' | 'raft' = 'standalone';
    let nodeCount = 0;
    let topologyRefused = false;
    // Every probe runs at once; the connect does not wait for them.
    const probes = adminViewProbes(client);
    const settled = Promise.allSettled(probes.map(([, probe]) => probe()));
    // Each admin view is offered only when the server allows the caller the
    // view's own read route: a refusal (403) hides that view; any other
    // error keeps it, so the view shows its own error.
    const refusedViews = settled.then((results) => refusedViewsOf(probes, results));
    try {
        const topology = await client.admin.getTopology();
        const replicaIds = new Set<string>();
        for (const shard of topology.shards ?? []) {
            for (const replicaId of Object.keys(shard.nodes ?? {})) {
                replicaIds.add(replicaId);
            }
        }
        nodeCount = replicaIds.size;
        serverMode = nodeCount >= 1 ? 'raft' : 'standalone';
    } catch (err) {
        // No topology endpoint (minimal embeddable server), forbidden, or
        // unreachable → treat as standalone; cluster surfaces stay hidden.
        if (isRefused(err)) topologyRefused = true;
    }
    return { serverMode, nodeCount, topologyRefused, refusedViews };
}

/**
 * The read route each probed admin view loads first. Views not listed
 * (settings, daemon) are local to the client and never hidden by a probe.
 */
function adminViewProbes(client: Client): Array<[string, () => Promise<unknown>]> {
    return [
        ['dashboard', () => client.admin.status()],
        ['cluster', () => client.admin.peers()],
        ['rebalance', () => client.rebalance.getImbalanceReport()],
        ['seal-manager', () => client.seal.status()],
        ['tenants', () => client.tenants.list()],
        ['users', () => client.users.list({})],
        ['roles', () => client.roles.list({})],
        ['groups', () => client.groups.list({})],
        ['policies', () => client.abacPolicies.list()],
        ['volume-pools', () => client.volumePools.list()],
        ['certificates', () => client.certs.list('')],
        ['credentials', () => client.credentials.list()],
        ['tenant-keys', () => client.dek.status()],
        ['databases', () => client.database.list()],
        ['backups', () => client.backups.list()],
        ['audit-log', () => client.audit.query({})],
        // No provider names, so only an absent service answers 404 here.
        ['embeddings', () => client.embedding.listModels()],
    ];
}

/** Whether the server allowed the caller this admin view's read route. */
export function adminViewAllowed(profileId: string, view: string): boolean {
    return !(connManagerStore.refusedAdminViews[profileId] ?? []).includes(view);
}

/**
 * Admin views a delegated role may be granted on its own, without the
 * topology or the tenant list: the probe ids of {@link adminViewProbes} minus
 * dashboard, seal-manager, databases and tenant-keys, whose read routes a
 * plain user may reach (the built-in operator role holds dek:status for its
 * rotation runs, so the keyring status answers a plain operator).
 */
const DELEGATED_ADMIN_VIEWS: readonly string[] = [
    'cluster',
    'rebalance',
    'users',
    'roles',
    'groups',
    'policies',
    'volume-pools',
    'certificates',
    'credentials',
    'backups',
    'audit-log',
    'embeddings',
];

/**
 * The marker a view probe records when the view's service is absent from the
 * server (no embedding provider configured, say). The view stays offered, so
 * its page can say what is missing, but the absence is no grant: a caller
 * refused everything else is still a plain user.
 */
function absentView(view: string): string {
    return `${view}:absent`;
}

/**
 * The marker a view probe records when the view's read route failed with
 * anything but a refusal or an absent service. The view stays offered (its
 * page shows its own error), but the failure is no grant.
 */
function erroredView(view: string): string {
    return `${view}:error`;
}

/**
 * The marker a profile's first view probe holds until it settles. A caller
 * the server refused the topology is no admin until a probe of its own
 * proves otherwise, so the rail offers it no admin view meanwhile.
 */
const VIEW_PROBES_PENDING = 'probes:pending';

/** Whether a probe result proves no grant of view: refused, absent or failed. */
function viewNotGranted(refused: readonly string[], view: string): boolean {
    return refused.includes(view) || refused.includes(absentView(view)) || refused.includes(erroredView(view));
}

/**
 * Whether the caller administers anything on this server: a server
 * administrator reads the topology, a tenant administrator its tenant list,
 * and a delegated role (one allowed the user list or the audit log, say)
 * one of the {@link DELEGATED_ADMIN_VIEWS}. A caller refused the topology
 * is a plain user, offered no admin view even where a read route (its own
 * databases, the seal status) is open to it, until a settled probe shows its
 * tenant list or a delegated view answering: a refusal, an absent service or
 * a failed read grants nothing. Each view the section shows is still
 * filtered by {@link adminViewAllowed}.
 */
export function hasAdminViews(profileId: string): boolean {
    const refused = connManagerStore.refusedAdminViews[profileId] ?? [];
    if (!refused.includes('topology')) return true;
    if (refused.includes(VIEW_PROBES_PENDING)) return false;
    return !(
        viewNotGranted(refused, 'tenants') &&
        DELEGATED_ADMIN_VIEWS.every((view) => viewNotGranted(refused, view))
    );
}

/**
 * Whether a settled probe proved the caller this view's read route, for a
 * caller that administers nothing (see {@link hasAdminViews}). Tenant keys is
 * the one such view: a role holding only dek:status (and dek:rotate) runs
 * its own tenant's keyring without being an administrator, so the rail keeps
 * that page for it outside the admin section. A pending probe, a refusal, an
 * absent service or a failed read proves nothing.
 */
export function selfServiceViewGranted(profileId: string, view: 'tenant-keys'): boolean {
    const refused = connManagerStore.refusedAdminViews[profileId] ?? [];
    if (refused.includes(VIEW_PROBES_PENDING)) return false;
    return !viewNotGranted(refused, view);
}

/**
 * A refusal (403), from a TransportError or from an SDK module that
 * reports the status in its error message ("... failed: 403 ...").
 */
function isRefused(err: unknown): boolean {
    if (err instanceof TransportError && (err.statusCode === 401 || err.statusCode === 403)) return true;
    if (!(err instanceof Error)) return false;
    // A REST error without a status names it in its message; a desktop
    // (Wails) error carries no status, only the Go client's refusal text:
    // "unauthenticated: ..." for a refused credential, the server's
    // "permission denied" (or the gRPC PermissionDenied code) for a role.
    return /failed: 40[13]\b/.test(err.message) || DESKTOP_REFUSAL.test(err.message);
}

/** The refusal wording the desktop's Go transport clients give a 401 or 403. */
const DESKTOP_REFUSAL = /^unauthenticated\b|permission denied|code = (?:PermissionDenied|Unauthenticated)\b/i;

/** True when err is the server's refusal of the caller (HTTP 403). */
export function isForbidden(err: unknown): boolean {
    return err instanceof TransportError && err.statusCode === 403;
}

/**
 * Reports whether the active server is a multi-node Raft cluster, which is what
 * the database wizard's Raft steps (replica count, etcd) need. A single-node
 * Raft server is "raft" for the admin nav but gets the wizard's single-node
 * steps. A desktop profile recorded as clustered carries no node count (0) and
 * stays multi-node.
 */
export function isMultiNodeServer(): boolean {
    if (connManagerStore.activeServerMode !== 'raft') return false;
    const n = connManagerStore.activeClusterNodeCount;
    return n === 0 || n > 1;
}

/**
 * Applies detected topology to a web profile in the store and to the active
 * server-mode fields. Persists the updated profile so the mode survives
 * reloads without re-probing being strictly required.
 */
async function applyWebServerMode(client: Client, profileId: string): Promise<void> {
    const { serverMode, nodeCount, topologyRefused, refusedViews } = await detectWebServerMode(client);
    const generation = (viewProbeGeneration.get(profileId) ?? 0) + 1;
    viewProbeGeneration.set(profileId, generation);
    const topologyViews = topologyRefused ? ['topology'] : [];
    connManagerStore.profiles = connManagerStore.profiles.map((p) =>
        p.id === profileId ? { ...p, serverMode, clusterNodeCount: nodeCount } : p,
    );
    // Views refused by an earlier probe stay hidden until this probe settles.
    // With no earlier probe, the caller holds no admin view until this one
    // settles (see hasAdminViews): a plain user is never shown the admin
    // groups while its probes are still in flight.
    const earlierViews = (connManagerStore.refusedAdminViews[profileId] ?? []).filter((v) => v !== 'topology');
    const pending = earlierViews.length === 0 ? [VIEW_PROBES_PENDING] : [];
    connManagerStore.refusedAdminViews = {
        ...connManagerStore.refusedAdminViews,
        [profileId]: [...topologyViews, ...earlierViews, ...pending],
    };
    if (connManagerStore.activeProfileId === profileId) {
        connManagerStore.activeServerMode = serverMode;
        connManagerStore.activeClusterNodeCount = nodeCount;
    }
    // The view probes settle later; only the newest probe of a profile applies.
    void refusedViews.then((views) => {
        if (viewProbeGeneration.get(profileId) !== generation) return;
        connManagerStore.refusedAdminViews = {
            ...connManagerStore.refusedAdminViews,
            [profileId]: [...topologyViews, ...views],
        };
    });
    await persistence.save(client, connManagerStore.profiles).catch(() => {
        // Persistence is best-effort; the in-memory mode is what the UI reads.
    });
}


/**
 * Desktop: probe each admin view's read route on the active connection and
 * hide the views the caller is refused (401/403), as the web mode does. The
 * Wails client always talks to the active profile's connection, so only the
 * active profile is probed. The probes settle in the background; only the
 * newest probe of a profile applies.
 */
function applyDesktopViewProbes(client: Client, profileId: string): void {
    const generation = (viewProbeGeneration.get(profileId) ?? 0) + 1;
    viewProbeGeneration.set(profileId, generation);
    // The topology read is probed too, as the web mode does: a caller refused
    // it and every delegated view gets no admin section (see hasAdminViews).
    const probes: Array<[string, () => Promise<unknown>]> = [
        ['topology', () => client.admin.getTopology()],
        ...adminViewProbes(client),
    ];
    void Promise.allSettled(probes.map(([, probe]) => Promise.resolve().then(probe))).then((results) => {
        if (viewProbeGeneration.get(profileId) !== generation) return;
        connManagerStore.refusedAdminViews = {
            ...connManagerStore.refusedAdminViews,
            [profileId]: refusedViewsOf(probes, results),
        };
    });
}

/** The newest admin-view probe started per profile. */
const viewProbeGeneration = new Map<string, number>();

/**
 * Resolves the connection state for a web-mode profile by querying the REST
 * client for the server's seal status. The REST client is already connected
 * to the server origin at this point.
 */
async function resolveWebConnectionState(
    client: Client,
    profile: ConnectionProfile,
): Promise<ConnectionState> {
    try {
        const status = await client.seal.status();
        if (status.sealed) {
            return { profileId: profile.id, status: 'sealed', isEmbedded: false };
        }
        if (!status.initialized) {
            // The SDK returns initialized=false both when the barrier
            // genuinely needs initialization AND when the barrier service
            // isn't configured at all (404 → synthetic response). Probe a
            // known endpoint to distinguish: if database.list succeeds the
            // server is healthy and barrier-less, not uninitialized.
            try {
                await client.database.list();
                return { profileId: profile.id, status: 'connected', isEmbedded: false };
            } catch {
                return { profileId: profile.id, status: 'needs-init', isEmbedded: false };
            }
        }
        return { profileId: profile.id, status: 'connected', isEmbedded: false };
    } catch (err: unknown) {
        // A 403 is the server refusing an authenticated caller whose role
        // lacks the seal-status permission: the server is reachable and
        // serves this caller, only the seal state is unknown to it. The
        // shared seal snapshot belongs to whichever server answered before:
        // forget it, so the badge and seal sheet say unknown, not that
        // server's state.
        if (isForbidden(err)) {
            resetSealStatus();
            return { profileId: profile.id, status: 'connected', isEmbedded: false };
        }
        return { profileId: profile.id, status: 'error', isEmbedded: false, error: 'Unreachable' };
    }
}

/**
 * Connects to the server described by the given profile.
 *
 * Updates the profile's connection state in the store on success.
 *
 * @param client    - The SDK client singleton.
 * @param profileId - ID of the profile to connect.
 * @returns The resulting connection state.
 */
/**
 * Base address the web-mode REST client was last connected to by
 * connectProfile. null means App.svelte's initial connect to the page
 * origin.
 */
let webConnectedBase: string | null = null;

/**
 * The REST base URL a web profile targets: its saved server address, or the
 * page origin for the built-in profile (and when no profile is known). This
 * is the single place the web UI picks its REST target; connectProfile,
 * setActiveProfile and startup (webStartupTarget, loadWebProfiles) all use it.
 */
export function webProfileTarget(profile: ConnectionProfile | undefined): string {
    return profile?.external?.address || window.location.origin;
}

/**
 * The REST target App.initialize connects to before loading profiles: the
 * persisted active profile's address, so a reload with an external profile
 * saved as active talks to that server rather than the page origin.
 */
export function webStartupTarget(): string {
    const activeId = webGetActiveProfileId();
    const raw = localStorage.getItem(WEB_PROFILES_KEY);
    if (activeId === '' || raw === null) return window.location.origin;
    try {
        const profiles = JSON.parse(raw) as ConnectionProfile[];
        return webProfileTarget(profiles.find((p) => p.id === activeId));
    } catch {
        return window.location.origin;
    }
}

/**
 * Points the shared REST client at the profile's target. A client connected
 * to another server is disconnected first, and a transport closed by
 * connection.disconnect() is reopened. Only one server is reachable at a
 * time, so every other profile still marked live is marked disconnected:
 * the UI never labels one server while requests reach another.
 */
async function retargetWebClient(
    client: Client,
    profile: ConnectionProfile,
): Promise<void> {
    // Disable and invalidate every other profile's view BEFORE the client
    // leaves its server. RestClient.connection.connect marks the client
    // connected after the new server's /health and then awaits its /status;
    // if the old profile still read "connected" during that window, its
    // admin view and destructive actions would send requests to the new
    // server (deleting A's displayed credential could delete B's).
    let changed = false;
    const states = new Map(connManagerStore.states);
    for (const [id, state] of states) {
        if (id !== profile.id && state.status !== 'disconnected' && state.status !== 'error') {
            states.set(id, { profileId: id, status: 'disconnected', isEmbedded: false });
            changed = true;
        }
    }
    if (changed) connManagerStore.states = states;

    const target = webProfileTarget(profile);
    const current = webConnectedBase ?? window.location.origin;
    if (!client.connection.isConnected() || current !== target) {
        // The client no longer names a recorded server until connect succeeds.
        webConnectedBase = null;
        try {
            if (client.connection.isConnected()) {
                await client.connection.disconnect();
            }
            await client.connection.connect(target);
            webConnectedBase = target;
        } catch {
            // Unreachable: resolveWebConnectionState reports the error state.
        }
    }
}

/**
 * Tail of the web-mode profile switch queue. Every operation that retargets
 * the shared REST client and then probes or activates a profile runs on this
 * chain, one at a time: RestClient.connection.connect changes baseUrl before
 * it awaits /health, so two overlapping switches could otherwise record one
 * profile as connected while the client points at the other.
 */
let webSwitchChain: Promise<unknown> = Promise.resolve();

/**
 * serializeWebSwitch runs op after every previously queued web profile
 * switch has settled, whether it succeeded or failed.
 */
function serializeWebSwitch<T>(op: () => Promise<T>): Promise<T> {
    const run = webSwitchChain.then(op, op);
    webSwitchChain = run.catch(() => undefined);
    return run;
}

export async function connectProfile(
    client: Client,
    profileId: string,
): Promise<ConnectionState> {
    // Mark as connecting immediately so the UI can reflect the transition.
    const connecting: ConnectionState = {
        profileId,
        status: 'connecting',
        isEmbedded: isEmbeddedProfile(profileId),
    };
    connManagerStore.states = new Map(connManagerStore.states).set(
        profileId,
        connecting,
    );

    if (isDesktop()) {
        try {
            const raw = await client.connectionManager.connect(profileId);
            const state = raw as unknown as ConnectionState;
            connManagerStore.states = new Map(connManagerStore.states).set(
                profileId,
                state,
            );
            if (state.status === 'connected' && connManagerStore.activeProfileId === profileId) {
                applyDesktopViewProbes(client, profileId);
            }
            return state;
        } catch (err: unknown) {
            // Clear the "connecting" placeholder so the sidebar spinner stops.
            // Callers catch this exception and present the error to the user.
            const errState: ConnectionState = {
                profileId,
                status: 'error',
                isEmbedded: isEmbeddedProfile(profileId),
                error: err instanceof Error ? err.message : String(err),
            };
            connManagerStore.states = new Map(connManagerStore.states).set(
                profileId,
                errState,
            );
            throw err;
        }
    }

    // Web mode: resolve state by probing the REST endpoint.
    const profile = connManagerStore.profiles.find((p) => p.id === profileId);
    if (profile === undefined) {
        const errState: ConnectionState = { profileId, status: 'error', isEmbedded: false, error: 'Profile not found' };
        connManagerStore.states = new Map(connManagerStore.states).set(profileId, errState);
        return errState;
    }
    // Point the REST client at the profile's saved server address; without
    // this the probe below and every later read would go to whichever
    // server was connected before. The connect, probe and topology read run
    // as one serialized switch so an overlapping connect cannot retarget the
    // client between them.
    return serializeWebSwitch(async () => {
        await retargetWebClient(client, profile);
        const state = await resolveWebConnectionState(client, profile);
        connManagerStore.states = new Map(connManagerStore.states).set(profileId, state);

        // Probe live topology on a successful connect so cluster surfaces appear
        // immediately for multi-node servers (mirrors loadWebProfiles).
        if (state.status === 'connected') {
            await applyWebServerMode(client, profileId);
        }
        return state;
    });
}

/**
 * Disconnects the profile with the given ID.
 *
 * Updates the store to reflect the disconnected status.
 *
 * @param client    - The SDK client singleton.
 * @param profileId - ID of the profile to disconnect.
 */
export async function disconnectProfile(
    client: Client,
    profileId: string,
): Promise<void> {
    if (isDesktop()) {
        await client.connectionManager.disconnect(profileId);
    }
    const disconnected: ConnectionState = {
        profileId,
        status: 'disconnected',
        isEmbedded: isEmbeddedProfile(profileId),
    };
    connManagerStore.states = new Map(connManagerStore.states).set(
        profileId,
        disconnected,
    );
}

/**
 * Saves a profile (insert or replace by id) and adds it to the store.
 *
 * Desktop mode delegates to the Wails ConnectionManagerBinding; web mode
 * persists the updated list to localStorage, since the REST client has no
 * connection-manager backend.
 *
 * @param client  - The SDK client singleton.
 * @param profile - The profile to save.
 */
export async function saveProfile(
    client: Client,
    profile: ConnectionProfile,
): Promise<void> {
    const updated = [
        ...connManagerStore.profiles.filter((p) => p.id !== profile.id),
        profile,
    ];
    if (isDesktop()) {
        await client.connectionManager.saveProfile(profile as never);
    } else {
        await persistence.save(client, updated);
    }
    connManagerStore.profiles = updated;
}

/**
 * Deletes a saved profile and removes it from the store.
 *
 * Throws if the profile is marked builtin — the UI must prevent this, but
 * the store enforces it as a second layer of defence.
 *
 * @param client    - The SDK client singleton.
 * @param profileId - ID of the profile to delete.
 */
export async function deleteProfile(
    client: Client,
    profileId: string,
): Promise<void> {
    const profile = connManagerStore.profiles.find((p) => p.id === profileId);
    if (profile?.builtin === true) {
        throw new Error('Built-in profiles cannot be deleted.');
    }

    if (isDesktop()) {
        await client.connectionManager.deleteProfile(profileId);
    } else {
        const updated = connManagerStore.profiles.filter((p) => p.id !== profileId);
        await persistence.save(client, updated);
    }

    connManagerStore.profiles = connManagerStore.profiles.filter(
        (p) => p.id !== profileId,
    );
    const next = new Map(connManagerStore.states);
    next.delete(profileId);
    connManagerStore.states = next;
    if (connManagerStore.activeProfileId === profileId) {
        connManagerStore.activeProfileId = '';
        connManagerStore.activeServerMode = '';
        connManagerStore.activeClusterNodeCount = 0;
        if (!isDesktop()) {
            webSetActiveProfileId('');
        }
    }
}

/**
 * Sets the active profile that the rest of the application operates against.
 *
 * Populates activeServerMode and activeClusterNodeCount from the profile.
 *
 * @param client    - The SDK client singleton.
 * @param profileId - ID of the profile to make active.
 */
export async function setActiveProfile(
    client: Client,
    profileId: string,
): Promise<void> {
    if (isDesktop()) {
        await client.connectionManager.setActive(profileId);
        markProfileActive(profileId);
        if (connManagerStore.states.get(profileId)?.status === 'connected') applyDesktopViewProbes(client, profileId);
        return;
    }
    // Activation retargets the REST client: reads and destructive operations
    // must reach the server the UI now labels as active. It runs on the same
    // serialized switch queue as connectProfile, so the client target, the
    // probed state and the active label always name one profile.
    await serializeWebSwitch(async () => {
        webSetActiveProfileId(profileId);
        const target = connManagerStore.profiles.find((p) => p.id === profileId);
        if (target !== undefined) {
            await retargetWebClient(client, target);
            const state = await resolveWebConnectionState(client, target);
            connManagerStore.states = new Map(connManagerStore.states).set(profileId, state);
        }
        markProfileActive(profileId);
    });
}

/**
 * markProfileActive records profileId as the active profile in local state:
 * the active id, its lastUsed timestamp and its server topology metadata.
 */
function markProfileActive(profileId: string): void {
    // The seal snapshot describes the previously active server; a switch
    // leaves it unknown until the new server's status is read.
    if (connManagerStore.activeProfileId !== profileId) resetSealStatus();
    connManagerStore.activeProfileId = profileId;

    // Refresh the lastUsed timestamp on the profile in local state.
    connManagerStore.profiles = connManagerStore.profiles.map((p) =>
        p.id === profileId ? { ...p, lastUsed: new Date().toISOString() } : p,
    );

    // Propagate server topology metadata to the store.
    const profile = connManagerStore.profiles.find((p) => p.id === profileId);
    if (profile !== undefined) {
        connManagerStore.activeServerMode = profile.serverMode ?? '';
        connManagerStore.activeClusterNodeCount = profile.clusterNodeCount ?? 0;
    }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/**
 * Returns true when the identified profile is of type 'embedded'.
 *
 * Used to populate ConnectionState.isEmbedded for optimistic updates where
 * the full profile data is already in the store.
 */
function isEmbeddedProfile(profileId: string): boolean {
    const profile = connManagerStore.profiles.find((p) => p.id === profileId);
    return profile?.type === 'embedded';
}
