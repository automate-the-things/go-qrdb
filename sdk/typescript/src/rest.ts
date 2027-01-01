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

import {
    ceremonyOfficerWire,
    decodeBase64Utf8,
    decodeMVCCKV,
    decodeOpResponses,
    decodeRestoreResult,
    decodeWatchEventKV,
    deepSnakeToCamel,
    deepCamelToSnake,
    distanceMetricToRestWire,
    encodeBase64Utf8,
    holderEnrolmentWire,
    normalizeDatabaseBarrierStatus,
    normalizeOfficerStatus,
    indexTypeToRestWire,
    normalizeVectorEnumFields,
    normalizeVectorIDField,
    vectorIDToWire,
    indexParamsToWire,
    rebuildProgressFromWire,
    compactionProgressFromWire,
    searchResponseFromWire,
    type WireSearchResponse,
    type WireRebuildIndexResponse,
    type WireRebuildProgress,
    type WireCompactResponse,
    type WireCompactionProgress,
} from './transform.js';
import { encodePKCS12Base64 } from './pkcs12.js';
import type {
    AdminClient,
    AuditQueryClient,
    VlogClient,
    EmbeddingClient,
    VlogCreateRequest,
    VlogCreateResult,
    VlogListResult,
    VlogAppendRequest,
    VlogAppendResult,
    VlogGetRequest,
    VlogGetResult,
    VlogInclusionRequest,
    VlogInclusionProof,
    VlogConsistencyRequest,
    VlogConsistencyProof,
    VlogHead,
    VlogSignHeadResult,
    VlogRotateKeyRequest,
    VlogRotateKeyResult,
    VlogExpireRequest,
    VlogExpireResult,
    BackupClient,
    BatchClient,
    CeremonyClient,
    CertClient,
    Client,
    CollectionClient,
    ConnectionClient,
    ConnectionManagerClient,
    CredentialClient,
    DEKClient,
    DaemonClient,
    DatabaseClient,
    EmbeddedServerClient,
    IndexClient,
    InvitationClient,
    KVClient,
    KVGetOptions,
    KVPutOptions,
    LeaseClient,
    LockClient,
    MVCCClient,
    OfficerClient,
    RebalanceClient,
    RedeemInvitationOptions,
    RoleClient,
    GroupClient,
    UserAuthFactorClient,
    SealClient,
    ServerConfigClient,
    SQLClient,
    TenantClient,
    TimeSeriesClient,
    TransactionClient,
    UserClient,
    VectorClient,
    RAGClient,
    RAGIngestRequest,
    RAGIngestResponse,
    RAGQueryRequest,
    RAGQueryResponse,
    RAGListDocumentsRequest,
    RAGListDocumentsResponse,
    RAGDeleteDocumentRequest,
    RAGDeleteDocumentResponse,
    VolumePoolClient,
    ABACPolicyClient,
    VolumePoolMove,
    WatchClient,
    WatchHandle,
} from './interfaces.js';
import type {
    BatchDeleteVectorsRequest,
    BatchDeleteVectorsResponse,
    BatchResponse,
    BatchUpsertRequest,
    BatchUpsertResponse,
    BootstrapResult,
    ImportOptions,
    ImportContentOptions,
    ImportResult,
    CapabilitiesResponse,
    CeremonyInitializeRequest,
    CeremonyInitializeResponse,
    CeremonySignCSRRequest,
    CeremonySignCSRResponse,
    CeremonyStatusResponse,
    IssueCertRequest,
    EnrollCertRequest,
    EnrolledCert,
    DelegationPolicy,
    DelegationPolicyRequest,
    IssuedCertWithKey,
    CompactNamespaceRequest,
    CompactNamespaceResponse,
    CompactionProgress,
    AggFunc,
    CreateDatabaseRequest,
    CreateNamespaceRequest,
    DaemonStatus,
    DatabaseBarrierConfig,
    DatabaseBarrierStatus,
    DatabaseConnectionConfig,
    DatabaseRaftConfig,
    DatabaseProtocolConfig,
    DatabaseEtcdProtocolInfo,
    DatabaseSQLConfig,
    UpdateDatabaseSQLRequest,
    DatabaseCompactionConfig,
    UpdateDatabaseCompactionRequest,
    NodeCompactionBody,
    MintJoinTokenResponse,
    PendingJoinRequest,
    MetricFamily,
    CreateNamespaceResponse,
    Group,
    CreateGroupRequest,
    UpdateGroupRequest,
    ListGroupsRequest,
    ListGroupsResponse,
    GroupMember,
    AddUserAuthFactorRequest,
    AddUserAuthFactorResult,
    RotateUserAuthFactorRequest,
    UserAuthFactor,
    UserAuthFactorList,
    CreateRoleRequest,
    CreateUserRequest,
    CollectionInfo,
    CreateCollectionRequest,
    CurrentRevisionResponse,
    DatabaseInfo,
    DocumentResponse,
    InsertDocumentRequest,
    InsertDocumentResponse,
    ListCollectionsResponse,
    ListDocumentsRequest,
    ListDocumentsResponse,
    SQLQueryResult,
    UpdateDocumentRequest,
    DeleteNamespaceRequest,
    DeleteVectorRequest,
    EmbeddedConfig,
    EnableEncryptionRequest,
    EnableEncryptionResponse,
    ExportCertRequest,
    ExportCertResponse,
    GetCompactionProgressRequest,
    GetIndexStatsRequest,
    GetNamespaceInfoRequest,
    GetRebuildProgressRequest,
    GetVectorRequest,
    HealthResponse,
    HybridSearchRequest,
    HybridSearchResponse,
    IndexCreateRequest,
    IndexListResponse,
    IndexQueryResponse,
    IndexScanResponse,
    IndexStats,
    Invitation,
    InviteUserRequest,
    KVListResponse,
    KVScanResponse,
    LeaseInfo,
    LeaseListResponse,
    LockInfo,
    LockAcquireRequest,
    LockReleaseRequest,
    LockExtendRequest,
    LockListResponse,
    ListCertsResponse,
    ListNamespacesRequest,
    ListNamespacesResponse,
    AuthorizeRequest,
    AuthorizeDecision,
    ListPermissionsResponse,
    ReconcileRolesResponse,
    ReconcileAllTenantsRolesResponse,
    PermissionInfo,
    ListRolesRequest,
    ListRolesResponse,
    ListUsersRequest,
    ListUsersResponse,
    ListVectorsRequest,
    ListVectorsResponse,
    MVCCKeyValue,
    NamespaceInfo,
    Op,
    PeersResponse,
    TopologyResponse,
    StartShardRequest,
    StateHashesResponse,
    RangeOptions,
    RangeResponse,
    RebuildIndexRequest,
    RebuildIndexResponse,
    RebuildProgress,
    RedeemInvitationRequest,
    RestoreRevisionRequest,
    RestoreRevisionResult,
    Role,
    SealStatus,
    ClusterSeal,
    ClusterMigration,
    SearchByIDRequest,
    SearchByMetadataRequest,
    SearchByMetadataResponse,
    SearchSimilarRequest,
    SearchSimilarResponse,
    StatusResponse,
    TSAggregateRequest,
    TSAggregateResponse,
    TSDataPoint,
    TSDeleteRequest,
    TSDeleteResponse,
    TSGetRetentionRequest,
    TSGetRetentionResponse,
    TSListMetricsRequest,
    TSListMetricsResponse,
    TSQueryRequest,
    TSQueryResponse,
    TSRichQueryRequest,
    TSRichQueryResponse,
    TSSetRetentionRequest,
    TransactionRequest,
    TransactionResponse,
    UnsealProgress,
    UpdateMetadataRequest,
    UpdateRoleRequest,
    UpdateUserRequest,
    UpsertVectorRequest,
    UpsertVectorResponse,
    User,
    VectorData,
    WatchEvent,
    WatchOptions,
    WatchResponse,
    CreateTenantRequest,
    CreateTenantResponse,
    GetTenantResponse,
    ListTenantsResponse,
    TenantInfo,
    UpdateTenantRequest,
    ListDeletedTenantsRequest,
    ListDeletedTenantsResponse,
    ReconcileDeletedTenantsResponse,
    UpdateTenantResponse,
    TenantBarrierInitRequest,
    TenantBarrierInitResponse,
    TenantBarrierUnsealRequest,
    TenantBarrierStatusResponse,
    UpdateTenantQuotasRequest,
    UpdateTenantQuotasResponse,
    UpdateTenantEntitlementsRequest,
    UpdateTenantEntitlementsResponse,
    VolumePool,
    ABACPolicy,
    VolumePoolDetail,
    ListVolumePoolsResponse,
    CreateVolumePoolRequest,
    UpdateVolumePoolRequest,
    ListVolumePoolTenantsRequest,
    ListVolumePoolTenantsResponse,
    TenantAdminCredential,
    TrustAnchorList,
    TenantDEKStatus,
    TenantDEKRewrapRequest,
    TenantDEKRewrapResult,
    ConfigInitializedResponse,
    BackupRequest,
    BackupInfo,
    RestoreRequest,
    RestoreResult,
    VerifyResult,
    ListBackupsResponse,
    ShardStatsResponse,
    RebalancePlanRequest,
    RebalancePlan,
    RebalanceResult,
    ImbalanceReport,
    ConnectionProfile,
    ConnectionState,
    OfficerRegisterRequest,
    OfficerRegisterResponse,
    OfficerStatus,
    OfficerRevokeRequest,
    QuorumRound,
    RekeyStartRequest,
    RecoveryKeysGenerateRequest,
    RecoveryKeysInfo,
    RecoveryKeyStatus,
    ShamirInitializeRequest,
    TenantOfficerRegisterRequest,
    TenantOfficerRevokeRequest,
    DatabaseOfficerRegisterRequest,
    DatabaseOfficerRevokeRequest,
    DatabaseOfficerUnenrolRequest,
    DatabaseRekeyStartRequest,
    DatabaseShamirInitializeRequest,
    DatabaseShamirInitializeResponse,
    TenantRekeyStartRequest,
    CredentialVersionInfo,
    CredentialRotateResult,
    EmbedRequest,
    EmbedResponse,
    BatchEmbedRequest,
    BatchEmbedResponse,
    ListEmbeddingModelsResponse,
} from './types.js';
import {
    ConfigError,
    DesktopOnlyError,
    KeyNotFoundError,
    NamespaceNotFoundError,
    NotImplementedError,
    RAGDocumentNotFoundError,
    RAGIngestError,
    DocumentTooLargeError,
    NotConnectedError,
    ShamirSplitMismatchError,
    ShamirSplitMissingError,
    TransportError,
    ConnectionChangedError,
    UnsupportedOptionError,
} from './errors.js';
import { auditEventsQuery } from './audit.js';
import type { AuditFilter, AuditPage, AuditVerifyResult, ChainContinuityResult } from './audit.js';
import {
    createGroupWire,
    groupFromWire,
    groupMemberFromWire,
    groupPageFromWire,
    updateGroupWire,
    type GroupMemberWire,
    type GroupWire,
    type ListGroupsWire,
} from './group-wire.js';
import {
    reconcileAllTenantsRolesFromWire,
    reconcileRolesFromWire,
    type ReconcileAllTenantsRolesWire,
    type ReconcileRolesWire,
} from './role-reconcile-wire.js';
import {
    addUserAuthFactorResultFromWire,
    addUserAuthFactorWire,
    parseUserIdAsString,
    rotateUserAuthFactorWire,
    userAuthFactorFromWire,
    userAuthFactorListFromWire,
    userIdToWireNumber,
    type AddUserAuthFactorWireResult,
    type RotateUserAuthFactorWireResult,
    type UserAuthFactorEnvelopeWire,
    type UserAuthFactorListWire,
} from './user-factor-wire.js';
import { parsePrometheusText } from './metrics.js';

// ---------------------------------------------------------------------------
// SDK version constant
// ---------------------------------------------------------------------------

/** Current SDK version string. */
const SDK_VERSION = '0.1.0';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/**
 * Issues a fetch request and parses the JSON response body.
 * All object keys in the response are transformed from snake_case to camelCase
 * so that SDK consumers see the camelCase field names declared in types.ts.
 * Throws {@link TransportError} on non-OK status codes.
 */
/**
 * Returns the server's refusal of a request as an Error whose message is the
 * server's own message: the `error` (a string, or an object's `message`) or
 * `message` field of a JSON error body. A body in no such shape is kept as
 * it came, so no refusal is ever shown blank.
 */
export function serverRefusal(body: string): Error {
    try {
        const parsed: unknown = JSON.parse(body);
        if (parsed !== null && typeof parsed === 'object') {
            const obj = parsed as Record<string, unknown>;
            const e = obj['error'];
            if (typeof e === 'string' && e !== '') return new Error(e);
            if (e !== null && typeof e === 'object') {
                const m = (e as Record<string, unknown>)['message'];
                if (typeof m === 'string' && m !== '') return new Error(m);
            }
            const m = obj['message'];
            if (typeof m === 'string' && m !== '') return new Error(m);
        }
    } catch {
        // Not JSON: the body itself is the server's text.
    }
    return new Error(body);
}

async function requestJSON<T>(
    baseUrl: string,
    path: string,
    init?: RequestInit,
    camel = true,
): Promise<T> {
    const url = baseUrl + path;
    const method = init?.method ?? 'GET';
    let resp: Response;
    try {
        resp = await fetch(url, init);
    } catch (err: unknown) {
        throw new TransportError(
            `${method} ${path}`,
            undefined,
            err instanceof Error ? err : new Error(String(err)),
        );
    }
    if (!resp.ok) {
        const body = await resp.text();
        throw new TransportError(
            `${method} ${path}`,
            resp.status,
            serverRefusal(body),
        );
    }
    const raw = await resp.json();
    return (camel ? deepSnakeToCamel(raw) : raw) as T;
}

/**
 * Issues a fetch request and returns nothing. Used for endpoints that
 * return 204 No Content or 200 with an ignored body.
 * Throws {@link TransportError} on non-OK status.
 */
async function requestVoid(baseUrl: string, path: string, init?: RequestInit): Promise<void> {
    const url = baseUrl + path;
    const method = init?.method ?? 'GET';
    let resp: Response;
    try {
        resp = await fetch(url, init);
    } catch (err: unknown) {
        throw new TransportError(
            `${method} ${path}`,
            undefined,
            err instanceof Error ? err : new Error(String(err)),
        );
    }
    if (!resp.ok) {
        const body = await resp.text();
        throw new TransportError(
            `${method} ${path}`,
            resp.status,
            serverRefusal(body),
        );
    }
}

/**
 * Sends a request through send when its body carries a secret -- a barrier
 * secret or passphrase, a PIN, a share, a recovery key or a token -- as the
 * Go REST transport's GuardBarrierSecret does: a base URL that is not
 * https:// is refused before any network I/O, and a redirect fails the
 * request instead of being followed, since a 307/308 would resend the
 * secret-bearing body to wherever the Location header points. A request
 * whose optional secret is absent (secret false) goes through send as is.
 */
function requestSecret<T>(
    send: (baseUrl: string, path: string, init?: RequestInit) => Promise<T>,
    baseUrl: string,
    path: string,
    init: RequestInit | undefined,
    secret: boolean,
): Promise<T> {
    if (!secret) {
        return send(baseUrl, path, init);
    }
    if (!isHTTPS(baseUrl)) {
        return Promise.reject(new ConfigError(
            'baseUrl',
            `${init?.method ?? 'GET'} ${path} sends a secret, which requires an https:// base URL`,
        ));
    }
    return send(baseUrl, path, { ...init, redirect: 'error' });
}

/**
 * Issues a fetch request and returns the decoded body, or undefined for
 * 204 No Content. Throws {@link TransportError} on non-OK status.
 */
async function requestOptionalJSON<T>(baseUrl: string, path: string, init?: RequestInit): Promise<T | undefined> {
    const method = init?.method ?? 'GET';
    let resp: Response;
    try {
        resp = await fetch(baseUrl + path, init);
    } catch (err: unknown) {
        throw new TransportError(
            `${method} ${path}`,
            undefined,
            err instanceof Error ? err : new Error(String(err)),
        );
    }
    if (!resp.ok) {
        throw new TransportError(`${method} ${path}`, resp.status, serverRefusal(await resp.text()));
    }
    if (resp.status === 204) {
        return undefined;
    }
    return deepSnakeToCamel(await resp.json()) as T;
}

/** raftSecret reports whether raft carries a discovery shared secret or join token. */
function raftSecret(raft: DatabaseRaftConfig | undefined): boolean {
    return Boolean(raft?.multicast?.sharedSecret || raft?.token?.token);
}

/** isHTTPS reports whether address is an https:// URL. */
function isHTTPS(address: string): boolean {
    try {
        return new URL(address).protocol === 'https:';
    } catch {
        return false;
    }
}

/**
 * Issues a fetch request and returns the response body as a raw text string.
 * Throws {@link TransportError} on non-OK status codes.
 */
async function requestText(baseUrl: string, path: string, init?: RequestInit): Promise<string> {
    const url = baseUrl + path;
    const method = init?.method ?? 'GET';
    let resp: Response;
    try {
        resp = await fetch(url, init);
    } catch (err: unknown) {
        throw new TransportError(
            `${method} ${path}`,
            undefined,
            err instanceof Error ? err : new Error(String(err)),
        );
    }
    if (!resp.ok) {
        const body = await resp.text();
        throw new TransportError(
            `${method} ${path}`,
            resp.status,
            serverRefusal(body),
        );
    }
    return resp.text();
}

/**
 * HTTP header that selects the target database within the authenticated
 * tenant's shard. Mirrors the server-side `rest.HeaderDatabase` constant.
 */
const HEADER_DATABASE = 'X-QRDB-Database';

/**
 * Sentinel name for the server's implicit database. Scoping to it is identical
 * to being unscoped: the server uses the well-known `system` bootstrap database
 * whenever no header is sent.
 */
const DATABASE_DEFAULT_SCOPE = 'system';

/**
 * Path prefixes for data-plane endpoints (KV, MVCC, transaction, batch, watch,
 * lease, lock, secondary index, time-series, and vector). Only requests to
 * these paths carry the {@link HEADER_DATABASE} scope header. Management,
 * admin, and system endpoints (databases, tenants, users, roles, certs,
 * barrier, ceremony, seal, cluster, snapshot, audit, permissions, SQL) are
 * never database-scoped via the header.
 */
const DATA_PLANE_PREFIXES: readonly string[] = [
    '/kv',
    '/tx',
    '/batch',
    '/watch',
    '/lease',
    '/lock',
    '/index',
    '/ts',
    '/vector',
    '/vlog',
    '/v1/rag',
];

/**
 * Reports whether a request path targets a data-plane endpoint and therefore
 * should carry the database scope header. A prefix matches only on a path-
 * segment boundary (exact, `/` separator, or `?` query start) so that, e.g.,
 * `/kv` and `/kv/scan` match while an unrelated path beginning with the same
 * letters would not.
 */
function isDataPlanePath(path: string): boolean {
    return DATA_PLANE_PREFIXES.some(
        (prefix) =>
            path === prefix ||
            path.startsWith(`${prefix}/`) ||
            path.startsWith(`${prefix}?`),
    );
}

/** Builds a query string from a record of optional key-value pairs. */
function buildQuery(params: Record<string, string | number | boolean | undefined>): string {
    const parts: string[] = [];
    for (const [k, v] of Object.entries(params)) {
        if (v !== undefined && v !== '') {
            parts.push(`${encodeURIComponent(k)}=${encodeURIComponent(String(v))}`);
        }
    }
    return parts.length > 0 ? `?${parts.join('&')}` : '';
}

/**
 * Encodes an object as a JSON request body with the appropriate content type
 * header. All object keys are recursively converted from camelCase to
 * snake_case before serialization so that the Go server's `json:"snake_case"`
 * struct tags are matched correctly.
 *
 * Keys that are already snake_case (e.g. hand-written membership payloads like
 * `{ shard_id, replica_id, address }`) round-trip safely because
 * `camelToSnakeKey` only transforms uppercase characters and leaves lowercase
 * underscore sequences unchanged.
 */
function jsonBody(data: unknown): RequestInit {
    return {
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(deepCamelToSnake(data)),
    };
}

/** Size of one append chunk of a batch import session (1 MiB). */
export const IMPORT_CHUNK_BYTES = 1024 * 1024;

/**
 * The batch import file formats, "auto" first: the fixed protocol list
 * pkg/service ImportFormats holds and the desktop binding reports, so the
 * browser client lists it without a server route (the GUI adds no server
 * API; see https://github.com/automate-the-things/qrdb-console). cmd/qrdb's TestImportFormatsParity_TypeScriptSDK
 * keeps the two lists equal.
 */
const IMPORT_FORMATS: readonly string[] = Object.freeze(['auto', 'csv', 'json', 'ndjson', 'yaml', 'archive']);

/**
 * Builds a JSON request body from an object already in wire form, without
 * re-casing any key (see holderEnrolmentWire).
 */
function wireBody(data: Record<string, unknown>): RequestInit {
    return {
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(data),
    };
}

// ---------------------------------------------------------------------------
// RestClient
// ---------------------------------------------------------------------------

/**
 * REST transport implementation of the QRDB {@link Client} interface.
 * Communicates with the QRDB REST API using the browser-native `fetch()` API.
 */
export class RestClient implements Client {
    private baseUrl: string;
    /**
     * Bumped by every connection.connect. A multi-request call pins the
     * origin and the generation it started on, and stops before a later
     * send if the client was reconnected in between.
     */
    private connectionGeneration = 0;
    private connected = false;
    private serverVersion = '';

    /**
     * The active database this client targets. When non-empty, every
     * data-plane request carries an `X-QRDB-Database` header so the server
     * namespaces the operation under `{tenant}/{database}/`. An empty value
     * (the default) leaves the header off, so the server falls back to the
     * `system` database.
     */
    private readonly activeDatabase: string;

    /**
     * @param baseUrl - The base URL of the QRDB REST API (e.g. `https://localhost:8443`).
     *   Trailing slashes are stripped automatically.
     * @param activeDatabase - Optional database scope. When empty the client is
     *   unscoped and data-plane requests target the server's `system` database.
     */
    constructor(baseUrl: string, activeDatabase = '') {
        this.baseUrl = baseUrl.replace(/\/$/, '');
        this.activeDatabase = activeDatabase;
    }

    /** @inheritdoc */
    databaseScoped(name: string): Client {
        // `system` and the empty string both map to the unscoped client: the
        // server uses the `system` bootstrap database when no header is
        // present, so there is no header to send for either.
        const target = name === DATABASE_DEFAULT_SCOPE ? '' : name;
        if (target === this.activeDatabase) {
            return this;
        }
        // A lightweight clone that shares the live connection snapshot but
        // carries its own immutable database scope. No global mutable state is
        // involved, so scopes never leak across clients.
        const scoped = new RestClient(this.baseUrl, target);
        scoped.connected = this.connected;
        scoped.serverVersion = this.serverVersion;
        return scoped;
    }

    // -----------------------------------------------------------------------
    // Connection
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get connection(): ConnectionClient {
        return {
            connect: async (address: string): Promise<void> => {
                this.connectionGeneration++;
                this.baseUrl = address.replace(/\/$/, '');
                try {
                    const health = await this.fetchJSON<HealthResponse>('/health');
                    if (health.status) {
                        this.connected = true;
                    }
                } catch (err: unknown) {
                    // A sealed server returns 503 on /health but is still
                    // reachable: its sealed-window listener serves the barrier
                    // endpoints (status/initialize/unseal). Treat this as
                    // connected-but-sealed so the seal init/unseal flow can
                    // proceed instead of surfacing a fatal connection error.
                    if (err instanceof TransportError && err.statusCode === 503) {
                        this.connected = true;
                    } else {
                        throw err;
                    }
                }
                // Attempt to retrieve server version from status endpoint.
                try {
                    const status = await this.fetchJSON<StatusResponse>('/status');
                    this.serverVersion = status.version ?? '';
                } catch {
                    // Non-fatal: version remains empty.
                }
            },
            disconnect: async (): Promise<void> => {
                this.connected = false;
            },
            isConnected: (): boolean => {
                return this.connected;
            },
            getVersion: (): Record<string, string> => {
                return {
                    sdk: SDK_VERSION,
                    server: this.serverVersion,
                };
            },
        };
    }

    // -----------------------------------------------------------------------
    // KV
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get kv(): KVClient {
        return {
            put: async (key: string, value: string, options?: KVPutOptions): Promise<void> => {
                this.ensureConnected();
                const q = buildQuery({ write_mode: options?.writeMode });
                await this.fetchVoid(`/kv/${encodeURIComponent(key)}${q}`, {
                    method: 'PUT',
                    body: value,
                });
            },
            get: async (key: string, options?: KVGetOptions): Promise<string> => {
                this.ensureConnected();
                const q = buildQuery({ consistency: options?.consistency });
                try {
                    return await this.fetchText(`/kv/${encodeURIComponent(key)}${q}`);
                } catch (err: unknown) {
                    if (err instanceof TransportError && err.statusCode === 404) {
                        throw new KeyNotFoundError(key);
                    }
                    throw err;
                }
            },
            delete: async (key: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/kv/${encodeURIComponent(key)}`, {
                    method: 'DELETE',
                });
            },
            list: async (prefix: string): Promise<string[]> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<KVListResponse>(`/kv${buildQuery({ prefix })}`,
                );
                return resp.keys as string[];
            },
            exists: async (key: string): Promise<boolean> => {
                this.ensureConnected();
                try {
                    await this.fetchText(`/kv/${encodeURIComponent(key)}`);
                    return true;
                } catch (err: unknown) {
                    if (err instanceof TransportError && err.statusCode === 404) {
                        return false;
                    }
                    throw err;
                }
            },
            scan: async (prefix: string): Promise<Record<string, string>> => {
                this.ensureConnected();
                // The pairs are keyed by the user's keys, so they are read as sent.
                const resp = await this.fetchRawJSON<KVScanResponse>(`/kv/scan${buildQuery({ prefix })}`,
                );
                // Wire values are base64 (Go marshals the `map[string][]byte`
                // payload as base64). Decode each to plaintext so the result
                // matches the Wails client and the REST single-key get().
                const pairs: Record<string, string> = {};
                for (const [k, v] of Object.entries(resp.pairs)) {
                    pairs[k] = decodeBase64Utf8(v);
                }
                return pairs;
            },
            // The guarded verbs take Go []byte fields, which encoding/json
            // carries as base64 (pkg/api/rest/handlers_guarded.go).
            putIfAbsent: async (key: string, value: string): Promise<boolean> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<{ stored: boolean }>('/kv/put-if-absent', {
                    method: 'POST',
                    ...jsonBody({ key, value: encodeBase64Utf8(value) }),
                });
                return resp.stored === true;
            },
            compareAndSwap: async (key: string, expected: string, next: string): Promise<boolean> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<{ swapped: boolean }>('/kv/compare-and-swap', {
                    method: 'POST',
                    ...jsonBody({
                        key,
                        expected: encodeBase64Utf8(expected),
                        next: encodeBase64Utf8(next),
                    }),
                });
                return resp.swapped === true;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Admin
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get admin(): AdminClient {
        return {
            health: async (): Promise<HealthResponse> => {
                this.ensureConnected();
                return this.fetchJSON<HealthResponse>('/health');
            },
            status: async (): Promise<StatusResponse> => {
                this.ensureConnected();
                return this.fetchJSON<StatusResponse>('/status');
            },
            peers: async (): Promise<PeersResponse> => {
                this.ensureConnected();
                return this.fetchJSON<PeersResponse>('/peers');
            },
            getTopology: async (): Promise<TopologyResponse> => {
                this.ensureConnected();
                return this.fetchJSON<TopologyResponse>('/admin/topology');
            },
            nodeCompaction: async (): Promise<DatabaseCompactionConfig | undefined> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<NodeCompactionBody>('/admin/node-compaction');
                return resp.compaction;
            },
            setNodeCompaction: async (compaction?: DatabaseCompactionConfig): Promise<DatabaseCompactionConfig | undefined> => {
                this.ensureConnected();
                const req: NodeCompactionBody = compaction === undefined ? {} : { compaction };
                const resp = await this.fetchJSON<NodeCompactionBody>('/admin/node-compaction', {
                    method: 'PUT',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(req),
                });
                return resp.compaction;
            },
            mintJoinToken: async (
                nodeId: string,
                ttlSeconds?: number,
                systemNode?: boolean,
            ): Promise<MintJoinTokenResponse> => {
                this.ensureConnected();
                if (systemNode) {
                    await this.requireSystemNodeRecord('admin.mintJoinToken');
                }
                return this.fetchJSON<MintJoinTokenResponse>('/v1/cluster/join-tokens', {
                    method: 'POST',
                    ...jsonBody({
                        node_id: nodeId,
                        ttl_seconds: ttlSeconds ?? 0,
                        ...(systemNode ? { system_node: true } : {}),
                    }),
                });
            },
            // REST is an authenticated remote transport: the server
            // authorizes the mint itself.
            joinTokenMintable: async (): Promise<boolean> => true,
            listJoinRequests: async (): Promise<PendingJoinRequest[]> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<{ requests?: PendingJoinRequest[] }>(
                    '/v1/cluster/join-requests',
                );
                return resp.requests ?? [];
            },
            approveJoinRequest: async (id: string, nodeId: string, systemNode?: boolean): Promise<void> => {
                this.ensureConnected();
                if (systemNode) {
                    await this.requireSystemNodeRecord('admin.approveJoinRequest');
                }
                await this.fetchJSON<unknown>('/v1/cluster/join-requests/approve', {
                    method: 'POST',
                    ...jsonBody({ id, node_id: nodeId, ...(systemNode ? { system_node: true } : {}) }),
                });
            },
            setSystemNode: async (replicaId: number, systemNode: boolean): Promise<void> => {
                this.ensureConnected();
                if (!Number.isSafeInteger(replicaId) || replicaId <= 0) {
                    throw new UnsupportedOptionError('admin.setSystemNode', 'replicaId',
                        `${replicaId} does not name one member exactly`);
                }
                await this.fetchJSON<unknown>('/v1/cluster/members/system-node', {
                    method: 'POST',
                    ...jsonBody({ replica_id: replicaId, system_node: systemNode }),
                });
            },
            rejectJoinRequest: async (id: string, reason: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchJSON<unknown>('/v1/cluster/join-requests/reject', {
                    method: 'POST',
                    ...jsonBody({ id, reason }),
                });
            },
            retireJoinIdentity: async (nodeId: string, reason: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchJSON<unknown>('/v1/cluster/join-identities/retire', {
                    method: 'POST',
                    ...jsonBody({ node_id: nodeId, reason }),
                });
            },
            addMember: async (
                shardId: number,
                replicaId: number,
                raftAddr: string,
            ): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/membership/add', {
                    method: 'POST',
                    ...jsonBody({ shard_id: shardId, replica_id: replicaId, address: raftAddr }),
                });
            },
            removeMember: async (shardId: number, replicaId: number): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/membership/remove', {
                    method: 'POST',
                    ...jsonBody({ shard_id: shardId, replica_id: replicaId }),
                });
            },
            requestSnapshot: async (shardId: number): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/snapshot', {
                    method: 'POST',
                    ...jsonBody({ shard_id: shardId }),
                });
            },
            drain: async (): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/drain', {
                    method: 'POST',
                });
            },
            promoteMember: async (shardId: number, replicaId: number): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/membership/promote', {
                    method: 'POST',
                    ...jsonBody({ shard_id: shardId, replica_id: replicaId }),
                });
            },
            addObserver: async (
                shardId: number,
                replicaId: number,
                raftAddr: string,
                identity?: string,
            ): Promise<void> => {
                this.ensureConnected();
                const body: Record<string, unknown> = {
                    shard_id: shardId,
                    replica_id: replicaId,
                    address: raftAddr,
                };
                if (identity !== undefined && identity !== '') body.identity = identity;
                await this.fetchVoid('/membership/add-observer', {
                    method: 'POST',
                    ...jsonBody(body),
                });
            },
            transferLeadership: async (shardId: number, replicaId: number): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/membership/transfer-leadership', {
                    method: 'POST',
                    ...jsonBody({ shard_id: shardId, replica_id: replicaId }),
                });
            },
            startShard: async (req: StartShardRequest): Promise<void> => {
                this.ensureConnected();
                const body: Record<string, unknown> = {
                    shard_id: req.shardId,
                    replica_id: req.replicaId,
                    join: req.join,
                };
                if (req.members !== undefined) body.members = { ...req.members };
                await this.fetchVoid('/admin/shards', {
                    method: 'POST',
                    ...jsonBody(body),
                });
            },
            stopShard: async (shardId: number): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/admin/shards/${encodeURIComponent(String(shardId))}`, {
                    method: 'DELETE',
                });
            },
            stateHashes: async (shardIds: readonly number[] = []): Promise<StateHashesResponse> => {
                this.ensureConnected();
                const params = new URLSearchParams();
                for (const id of shardIds) params.append('shard', String(id));
                const query = params.size > 0 ? `?${params.toString()}` : '';
                const resp = await this.fetchJSON<StateHashesResponse>(`/admin/state-hashes${query}`);
                return { ...resp, replicas: resp.replicas ?? [] };
            },
            capabilities: async (): Promise<CapabilitiesResponse> => {
                this.ensureConnected();
                return this.fetchJSON<CapabilitiesResponse>('/capabilities');
            },
            metrics: async (): Promise<MetricFamily[]> => {
                this.ensureConnected();
                return parsePrometheusText(await this.fetchText('/metrics'));
            },
        };
    }

    // -----------------------------------------------------------------------
    // MVCC
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get mvcc(): MVCCClient {
        return {
            putWithLease: async (
                key: string,
                value: string,
                leaseId: number,
            ): Promise<MVCCKeyValue> => {
                this.ensureConnected();
                const kv = await this.fetchJSON<MVCCKeyValue>(`/kv/${encodeURIComponent(key)}${buildQuery({ 'lease-id': leaseId })}`,
                    { method: 'PUT', body: value },
                );
                // Wire key/value are base64 (Go marshals MVCCKeyValue's []byte
                // fields that way); decode to plaintext for consistency with
                // kv.get/kv.scan.
                return decodeMVCCKV(kv);
            },
            getRevision: async (key: string): Promise<MVCCKeyValue> => {
                this.ensureConnected();
                const kv = await this.fetchJSON<MVCCKeyValue>(`/kv/${encodeURIComponent(key)}?revision=true`,
                );
                return decodeMVCCKV(kv);
            },
            getAtRevision: async (key: string, revision: number): Promise<MVCCKeyValue> => {
                this.ensureConnected();
                const kv = await this.fetchJSON<MVCCKeyValue>(`/kv/${encodeURIComponent(key)}${buildQuery({ 'at-revision': revision })}`,
                );
                return decodeMVCCKV(kv);
            },
            range: async (
                start: string,
                end: string,
                opts: RangeOptions,
            ): Promise<RangeResponse> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<RangeResponse>(`/kv/range${buildQuery({
                        start,
                        end,
                        limit: opts.limit,
                        revision: opts.revision,
                        'count-only': opts.countOnly ? 'true' : undefined,
                        'keys-only': opts.keysOnly ? 'true' : undefined,
                        'sort-order': sortOrderToString(opts.sortOrder),
                        'sort-target': sortTargetToString(opts.sortTarget),
                    })}`,
                );
                return { ...resp, kvs: (resp.kvs ?? []).map(decodeMVCCKV) };
            },
            compact: async (revision: number): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/kv/compact', {
                    method: 'POST',
                    ...jsonBody({ revision }),
                });
            },
            currentRevision: async (): Promise<number> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<CurrentRevisionResponse>('/kv/revision',
                );
                return resp.revision;
            },
            restoreToRevision: async (
                req: RestoreRevisionRequest,
            ): Promise<RestoreRevisionResult> => {
                this.ensureConnected();
                // prefix/keys are plaintext in the public API; base64-encode
                // them here to match the server's binary-safe []byte field
                // convention (POST /kv/restore), the same wire contract
                // MVCCKeyValue's key/value fields use.
                const body: Record<string, unknown> = { revision: req.revision };
                if (req.prefix !== undefined) {
                    body.prefix = encodeBase64Utf8(req.prefix);
                }
                if (req.keys !== undefined) {
                    body.keys = req.keys.map(encodeBase64Utf8);
                }
                if (req.dryRun !== undefined) {
                    body.dry_run = req.dryRun;
                }
                if (req.force !== undefined) {
                    body.force = req.force;
                }
                const result = await this.fetchJSON<RestoreRevisionResult>('/kv/restore', {
                    method: 'POST',
                    ...jsonBody(body),
                });
                // The response's change/conflict "key" fields are base64 on
                // the wire (server-side []byte, see restoreKeyChangeResponse
                // in pkg/api/rest/handlers_mvcc.go); decode to plaintext for
                // consistency with kv.get/kv.scan/mvcc.getRevision.
                return decodeRestoreResult(result);
            },
        };
    }

    // -----------------------------------------------------------------------
    // Transaction
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get transaction(): TransactionClient {
        return {
            execute: async (req: TransactionRequest): Promise<TransactionResponse> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<TransactionResponse>('/tx', {
                    method: 'POST',
                    ...jsonBody({
                        compares: req.compares.map(serializeCompare),
                        success_ops: req.successOps.map(serializeOp),
                        failure_ops: req.failureOps.map(serializeOp),
                    }),
                });
                // Get/Range ops within the transaction return MVCCKeyValue
                // results whose key/value are base64 on the wire; decode them
                // to plaintext for consistency with kv.get/kv.scan.
                return { ...resp, responses: decodeOpResponses(resp.responses) };
            },
        };
    }

    // -----------------------------------------------------------------------
    // Batch
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get batch(): BatchClient {
        return {
            execute: async (ops: readonly Op[]): Promise<BatchResponse> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<BatchResponse>('/batch', {
                    method: 'POST',
                    ...jsonBody({ ops: ops.map(serializeOp) }),
                });
                // Get/Range ops within the batch return MVCCKeyValue results
                // whose key/value are base64 on the wire; decode them to
                // plaintext for consistency with kv.get/kv.scan.
                return { ...resp, responses: decodeOpResponses(resp.responses) };
            },
            importFile: async (_filePath: string, _opts: ImportOptions): Promise<ImportResult> => {
                throw new DesktopOnlyError('batch.importFile');
            },
            importContent: async (data: Uint8Array | Blob, opts: ImportContentOptions): Promise<ImportResult> => {
                this.ensureConnected();
                return this.importContentSession(data, opts);
            },
            availableCodecs: async (): Promise<readonly string[]> => {
                throw new DesktopOnlyError('batch.availableCodecs');
            },
            availableImportFormats: async (): Promise<readonly string[]> => {
                this.ensureConnected();
                return [...IMPORT_FORMATS];
            },
        };
    }

    /**
     * Runs one chunked import session: begin, append each IMPORT_CHUNK_BYTES
     * piece with its sequence number, commit. Any failure after begin aborts
     * the session (best effort) and rethrows the original error.
     */
    private async importContentSession(data: Uint8Array | Blob, opts: ImportContentOptions): Promise<ImportResult> {
        // Every session request (begin, append, commit, abort) goes to the
        // server and database the session began on: an immutable client
        // snapshot taken before the first await, so a connect to another
        // address (or a scope change) while the body is read or a chunk is
        // in flight never splits one session across two origins. The
        // database is the one the options name, else the client's own scope;
        // each request carries that database's header.
        const scope =
            typeof opts.database === 'string' && opts.database !== ''
                ? opts.database === DATABASE_DEFAULT_SCOPE
                    ? ''
                    : opts.database
                : this.activeDatabase;
        const target = new RestClient(this.baseUrl, scope);
        target.connected = this.connected;
        target.serverVersion = this.serverVersion;
        // A copy into a plain ArrayBuffer: fetch's BodyInit refuses a view
        // over a SharedArrayBuffer.
        const bytes: Uint8Array<ArrayBuffer> =
            data instanceof Uint8Array ? new Uint8Array(data) : new Uint8Array(await data.arrayBuffer());
        const begin = await target.fetchJSON<{ sessionId: string }>('/batch/import/begin', {
            method: 'POST',
            ...jsonBody({
                format: opts.format,
                filename: opts.filename ?? '',
                key_field: opts.key_field,
                value_mode: opts.value_mode,
                value_field: opts.value_field ?? '',
                skip_header: opts.skip_header ?? false,
                transactional: opts.transactional ?? false,
                // The server refuses a non-empty collection (batch import
                // writes the KV keyspace only) rather than dropping it.
                ...(opts.collection ? { collection: opts.collection } : {}),
            }),
        });
        const base = `/batch/import/${encodeURIComponent(begin.sessionId)}`;
        try {
            let seq = 0;
            for (let off = 0; off < bytes.length; off += IMPORT_CHUNK_BYTES) {
                await target.fetchVoid(`${base}/append?seq=${seq}`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/octet-stream' },
                    body: bytes.subarray(off, Math.min(off + IMPORT_CHUNK_BYTES, bytes.length)),
                });
                seq++;
            }
            return await target.fetchJSON<ImportResult>(`${base}/commit`, { method: 'POST' });
        } catch (err: unknown) {
            try {
                await target.fetchVoid(`${base}/abort`, { method: 'POST' });
            } catch {
                // The session may already be gone (a failed commit ends it);
                // the original error is the one the caller needs.
            }
            throw err;
        }
    }

    // -----------------------------------------------------------------------
    // Watch (Server-Sent Events)
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get watch(): WatchClient {
        return {
            watch: async (key: string, opts: WatchOptions): Promise<WatchHandle> => {
                this.ensureConnected();
                return this.createSSEWatchHandle(
                    buildQuery({
                        key,
                        'start-revision': opts.startRevision,
                        'prev-kv': opts.prevKV ? 'true' : undefined,
                        'progress-notify': opts.progressNotify ? 'true' : undefined,
                    }),
                );
            },
            watchPrefix: async (prefix: string, opts: WatchOptions): Promise<WatchHandle> => {
                this.ensureConnected();
                return this.createSSEWatchHandle(
                    buildQuery({
                        key: prefix,
                        prefix: 'true',
                        'start-revision': opts.startRevision,
                        'prev-kv': opts.prevKV ? 'true' : undefined,
                        'progress-notify': opts.progressNotify ? 'true' : undefined,
                    }),
                );
            },
        };
    }

    /**
     * Creates a {@link WatchHandle} backed by a Server-Sent Events stream.
     * The SSE stream is consumed in the background and events are dispatched
     * to registered callbacks.
     */
    private createSSEWatchHandle(query: string): WatchHandle {
        const controller = new AbortController();
        const eventCallbacks: Array<(events: readonly WatchEvent[]) => void> = [];
        const cancelCallbacks: Array<(response: WatchResponse) => void> = [];
        let watchId = 0;

        const url = `${this.baseUrl}/watch${query}`;

        // Start the SSE stream asynchronously.
        void this.consumeSSE(
            url,
            controller.signal,
            (response: WatchResponse) => {
                if (watchId === 0 && response.watchId > 0) {
                    watchId = response.watchId;
                }
                if (response.canceled) {
                    for (const cb of cancelCallbacks) {
                        cb(response);
                    }
                } else if (response.events.length > 0) {
                    for (const cb of eventCallbacks) {
                        cb(response.events);
                    }
                }
            },
        );

        return {
            get id(): number {
                return watchId;
            },
            onEvent(callback: (events: readonly WatchEvent[]) => void): () => void {
                eventCallbacks.push(callback);
                return () => {
                    const idx = eventCallbacks.indexOf(callback);
                    if (idx >= 0) {
                        eventCallbacks.splice(idx, 1);
                    }
                };
            },
            onCancel(callback: (response: WatchResponse) => void): () => void {
                cancelCallbacks.push(callback);
                return () => {
                    const idx = cancelCallbacks.indexOf(callback);
                    if (idx >= 0) {
                        cancelCallbacks.splice(idx, 1);
                    }
                };
            },
            cancel: async (): Promise<void> => {
                controller.abort();
            },
        };
    }

    /**
     * Consumes a Server-Sent Events stream from the given URL and dispatches
     * parsed events to the callback. The stream is terminated when the abort
     * signal fires or the server closes the connection.
     */
    private async consumeSSE(
        url: string,
        signal: AbortSignal,
        callback: (response: WatchResponse) => void,
    ): Promise<void> {
        try {
            // Watch is a data-plane stream, so it carries the database scope
            // header when this client is scoped (the helper returns undefined
            // for unscoped clients, leaving the header off).
            const resp = await fetch(url, { signal, headers: this.scopeHeaders('/watch') });
            if (!resp.ok) {
                const body = await resp.text();
                throw new TransportError(
                    'GET /watch',
                    resp.status,
                    serverRefusal(body),
                );
            }
            if (!resp.body) {
                return;
            }

            const reader = resp.body.getReader();
            const decoder = new TextDecoder();
            let buffer = '';

            for (;;) {
                const { done, value } = await reader.read();
                if (done) {
                    break;
                }

                buffer += decoder.decode(value, { stream: true });

                // SSE frames are delimited by double newlines.
                const frames = buffer.split('\n\n');
                // Keep the last potentially-incomplete frame in the buffer.
                buffer = frames.pop() ?? '';

                for (const frame of frames) {
                    if (!frame.trim()) {
                        continue;
                    }
                    // Extract "data: {...}" lines.
                    for (const line of frame.split('\n')) {
                        if (line.startsWith('data: ')) {
                            const json = line.slice(6);
                            try {
                                const event = deepSnakeToCamel(
                                    JSON.parse(json) as unknown,
                                ) as WatchResponse;
                                normalizeWatchEventTypes(event);
                                // Each event's kv/prevKv carries base64
                                // key/value on the wire (Go marshals
                                // MVCCKeyValue's []byte fields that way);
                                // decode to plaintext so WatchEvent consumers
                                // (e.g. the GUI's WatchView) see the same
                                // plaintext kv.get/kv.scan already return.
                                callback({
                                    ...event,
                                    events: (event.events ?? []).map(decodeWatchEventKV),
                                });
                            } catch {
                                // Skip malformed JSON frames.
                            }
                        }
                    }
                }
            }
        } catch (err: unknown) {
            // AbortError is expected when the caller cancels the watch.
            if (err instanceof DOMException && err.name === 'AbortError') {
                return;
            }
            throw err;
        }
    }

    // -----------------------------------------------------------------------
    // Lease
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get lease(): LeaseClient {
        return {
            grant: async (ttl: number): Promise<LeaseInfo> => {
                this.ensureConnected();
                return this.fetchJSON<LeaseInfo>('/lease/grant',
                    { method: 'POST', ...jsonBody({ ttl }) },
                );
            },
            revoke: async (leaseId: number): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/lease/revoke', {
                    method: 'POST',
                    ...jsonBody({ lease_id: leaseId }),
                });
            },
            keepAlive: async (leaseId: number): Promise<LeaseInfo> => {
                this.ensureConnected();
                return this.fetchJSON<LeaseInfo>('/lease/keepalive',
                    { method: 'POST', ...jsonBody({ lease_id: leaseId }) },
                );
            },
            timeToLive: async (leaseId: number): Promise<LeaseInfo> => {
                this.ensureConnected();
                return this.fetchJSON<LeaseInfo>(`/lease/ttl${buildQuery({ lease_id: leaseId })}`,
                );
            },
            list: async (): Promise<readonly LeaseInfo[]> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<LeaseListResponse>('/lease/list',
                );
                return resp.leases;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Lock
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get lock(): LockClient {
        return {
            acquire: async (req: LockAcquireRequest): Promise<LockInfo> => {
                this.ensureConnected();
                return this.fetchJSON<LockInfo>('/lock/acquire',
                    { method: 'POST', ...jsonBody(req) },
                );
            },
            tryLock: async (req: LockAcquireRequest): Promise<LockInfo> => {
                this.ensureConnected();
                return this.fetchJSON<LockInfo>('/lock/trylock',
                    { method: 'POST', ...jsonBody(req) },
                );
            },
            release: async (req: LockReleaseRequest): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/lock/release', {
                    method: 'POST',
                    ...jsonBody(req),
                });
            },
            extend: async (req: LockExtendRequest): Promise<LockInfo> => {
                this.ensureConnected();
                return this.fetchJSON<LockInfo>('/lock/extend',
                    { method: 'POST', ...jsonBody(req) },
                );
            },
            status: async (key: string): Promise<LockInfo | null> => {
                this.ensureConnected();
                try {
                    return await this.fetchJSON<LockInfo>(`/lock/status${buildQuery({ key })}`,
                    );
                } catch (err: unknown) {
                    if (err instanceof TransportError && err.statusCode === 404) {
                        return null;
                    }
                    throw err;
                }
            },
            list: async (prefix?: string): Promise<LockListResponse> => {
                this.ensureConnected();
                return this.fetchJSON<LockListResponse>(`/lock/list${prefix ? buildQuery({ prefix }) : ''}`,
                );
            },
        };
    }

    // -----------------------------------------------------------------------
    // Index
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get index(): IndexClient {
        return {
            create: async (req: IndexCreateRequest): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/index/create', {
                    method: 'POST',
                    ...jsonBody(req),
                });
            },
            drop: async (name: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/index/drop', {
                    method: 'POST',
                    ...jsonBody({ name }),
                });
            },
            query: async (indexName: string, value: string): Promise<IndexQueryResponse> => {
                this.ensureConnected();
                return this.fetchJSON<IndexQueryResponse>(`/index/query${buildQuery({ index_name: indexName, value })}`,
                );
            },
            scan: async (
                indexName: string,
                start: string,
                end: string,
            ): Promise<IndexScanResponse> => {
                this.ensureConnected();
                // The REST endpoint serializes entries as a JSON object
                // (Go map[string][]string), not the IndexScanEntry[] array
                // the SDK contract declares (which matches the desktop/Wails
                // transport). Convert it here so callers can always iterate
                // scanResult.entries as an array regardless of transport.
                // Its keys are the indexed values, so they are read as sent.
                const raw = await this.fetchRawJSON<{ entries?: Record<string, string[]> }>(
                    '/index/scan',
                    {
                        method: 'POST',
                        // An empty bound is this method's open bound, and the
                        // server's is an absent one: JSON.stringify leaves
                        // undefined fields out.
                        ...jsonBody({
                            indexName,
                            start: start || undefined,
                            end: end || undefined,
                        }),
                    },
                );
                const entries = raw.entries ?? {};
                return {
                    entries: Object.entries(entries).map(([value, keys]) => ({
                        value,
                        keys: keys ?? [],
                    })),
                };
            },
            list: async (): Promise<IndexListResponse> => {
                this.ensureConnected();
                return this.fetchJSON<IndexListResponse>('/index/list');
            },
        };
    }

    // -----------------------------------------------------------------------
    // TimeSeries
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get timeSeries(): TimeSeriesClient | null {
        return {
            write: async (point: TSDataPoint): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/ts/write', {
                    method: 'POST',
                    ...wireBody({
                        metric: point.metric,
                        value: point.value,
                        timestamp: point.timestampNs,
                        tags: tagsArrayToMap(point.tags),
                    }),
                });
            },
            writeBatch: async (points: readonly TSDataPoint[]): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/ts/write-batch', {
                    method: 'POST',
                    ...wireBody({
                        points: points.map((p) => ({
                            metric: p.metric,
                            value: p.value,
                            timestamp: p.timestampNs,
                            tags: tagsArrayToMap(p.tags),
                        })),
                    }),
                });
            },
            query: async (req: TSQueryRequest): Promise<TSQueryResponse> => {
                this.ensureConnected();
                const tagsStr = req.tags
                    ? req.tags.map((t) => `${t.key}=${t.value}`).join(',')
                    : undefined;
                const raw = await this.fetchRawJSON<{ points: RawTSPoint[] | null }>(`/ts/query${buildQuery({
                        metric: req.metric,
                        start_ns: req.startNs,
                        end_ns: req.endNs,
                        tags: tagsStr,
                        limit: req.limit,
                        descending: req.descending ? 'true' : undefined,
                    })}`,
                );
                return { points: (raw.points ?? []).map(rawTSPointToPoint) };
            },
            aggregate: async (req: TSAggregateRequest): Promise<TSAggregateResponse> => {
                this.ensureConnected();
                const raw = await this.fetchJSON<{
                    results: { timestamp: number; value: number; count: number }[] | null;
                }>(`/ts/aggregate${buildQuery({
                        metric: req.metric,
                        start_ns: req.startNs,
                        end_ns: req.endNs,
                        function: aggFuncToString(req.function),
                        interval_ns: req.intervalNs,
                    })}`,
                );
                return {
                    results: (raw.results ?? []).map((r) => ({
                        timestampNs: r.timestamp,
                        value: r.value,
                        count: r.count,
                    })),
                };
            },
            writePoint: async (point: TSDataPoint): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/ts/write', {
                    method: 'POST',
                    ...wireBody({
                        metric: point.metric,
                        value: point.value,
                        timestamp: point.timestampNs,
                        tags: tagsArrayToMap(point.tags),
                    }),
                });
            },
            richQuery: async (req: TSRichQueryRequest): Promise<TSRichQueryResponse> => {
                this.ensureConnected();
                // Tag names are user data: send and read them verbatim
                // (wireBody / fetchRawJSON), never through the SDK's
                // camelCase <-> snake_case key conversion.
                const raw = await this.fetchRawJSON<{
                    metric: string;
                    tags?: Record<string, string>;
                    points: RawTSPoint[] | null;
                    aggregated_value?: number;
                    grouped_results?: {
                        tags: Record<string, string> | null;
                        points?: RawTSPoint[] | null;
                        aggregated_value?: number;
                    }[] | null;
                }>('/ts/query-rich', {
                    method: 'POST',
                    ...wireBody({
                        metric: req.metric,
                        tags: tagsArrayToMap(req.tags),
                        start_ns: req.startNs,
                        end_ns: req.endNs,
                        aggregation: req.aggregation ? aggFuncToString(req.aggregation) : undefined,
                        interval_ns: req.intervalNs,
                        group_by: req.groupBy,
                        limit: req.limit,
                        percentile: req.percentile,
                    }),
                });
                return {
                    metric: raw.metric,
                    tags: tagsMapToArray(raw.tags),
                    points: (raw.points ?? []).map(rawTSPointToPoint),
                    aggregatedValue: raw.aggregated_value,
                    groupedResults: (raw.grouped_results ?? []).map((g) => ({
                        tags: tagsMapToArray(g.tags ?? undefined),
                        points: (g.points ?? []).map(rawTSPointToPoint),
                        aggregatedValue: g.aggregated_value,
                    })),
                };
            },
            deleteSeries: async (req: TSDeleteRequest): Promise<TSDeleteResponse> => {
                this.ensureConnected();
                // The server parses ?tags= as comma-separated key=value pairs
                // and trims each part: a ',' or '=' inside a key or value, or
                // edge whitespace, would name another series filter than the
                // caller's, and an empty key is dropped (a wider delete).
                // Refuse it before anything is deleted.
                for (const t of req.tags ?? []) {
                    if (t.key === '') {
                        throw new ConfigError('tags.key', 'an empty tag key is dropped by the series filter');
                    }
                    for (const [field, part] of [['key', t.key], ['value', t.value]] as const) {
                        if (part.includes(',') || part.includes('=') || part !== part.trim()) {
                            throw new ConfigError(
                                `tags.${field}`,
                                `"${part}" contains ',' or '=' or edge whitespace, which the series filter cannot carry`,
                            );
                        }
                    }
                }
                const tags = req.tags && req.tags.length > 0
                    ? req.tags.map((t) => `${t.key}=${t.value}`).join(',')
                    : undefined;
                await this.fetchJSON<{ status: string }>(`/ts/series/${encodeURIComponent(req.metric)}${buildQuery({
                        tags,
                        start_ns: req.startNs || undefined,
                        end_ns: req.endNs || undefined,
                    })}`,
                    { method: 'DELETE' },
                );
                return {};
            },
            getRetention: async (req: TSGetRetentionRequest): Promise<TSGetRetentionResponse> => {
                this.ensureConnected();
                const raw = await this.fetchJSON<{
                    policy: { durationNs: number; resolutionNs?: number; aggregation?: string } | null;
                }>(`/ts/series/${encodeURIComponent(req.metric)}/retention`);
                // The server answers a zero-duration policy for a metric
                // without one: that is no retention policy.
                if (!raw.policy || !(raw.policy.durationNs > 0)) {
                    return { policy: null };
                }
                return {
                    policy: {
                        durationNs: raw.policy.durationNs,
                        resolutionNs: raw.policy.resolutionNs,
                        aggregation: aggFuncFromString(raw.policy.aggregation),
                    },
                };
            },
            setRetention: async (req: TSSetRetentionRequest): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/ts/series/${encodeURIComponent(req.metric)}/retention`, {
                    method: 'PUT',
                    ...jsonBody({
                        duration_ns: req.policy.durationNs,
                        resolution_ns: req.policy.resolutionNs,
                        aggregation: req.policy.aggregation
                            ? aggFuncToString(req.policy.aggregation)
                            : undefined,
                    }),
                });
            },
            listMetrics: async (req: TSListMetricsRequest): Promise<TSListMetricsResponse> => {
                this.ensureConnected();
                return this.fetchJSON<TSListMetricsResponse>(`/ts/metrics${buildQuery({
                        prefix: req.prefix,
                        limit: req.limit,
                    })}`,
                );
            },
        };
    }

    // -----------------------------------------------------------------------
    // Vector
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get vector(): VectorClient | null {
        return {
            createNamespace: async (
                req: CreateNamespaceRequest,
            ): Promise<CreateNamespaceResponse> => {
                this.ensureConnected();
                // The Go REST handler (vectorCreateNamespaceRequest) expects
                // distance_metric / index_type as canonical service strings,
                // not the SDK's numeric proto enums, and the index parameters
                // under index_config.
                const resp = await this.fetchJSON<{ success?: boolean; timestamp?: number }>('/vector/namespace',
                    {
                        method: 'POST',
                        ...jsonBody({
                            namespace: req.namespace,
                            dimension: req.dimension,
                            distance_metric: distanceMetricToRestWire(req.distanceMetric),
                            index_type: indexTypeToRestWire(req.indexType),
                            index_config: indexParamsToWire(req.indexParams),
                            shard_id: req.shardId,
                        }),
                    },
                );
                // The wire (vectorCreateNamespaceResponse) reports success.
                return { created: resp.success === true, timestamp: resp.timestamp ?? 0 };
            },
            deleteNamespace: async (req: DeleteNamespaceRequest): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/vector/namespace/delete',
                    { method: 'POST', ...jsonBody(req) },
                );
            },
            listNamespaces: async (
                req: ListNamespacesRequest,
            ): Promise<ListNamespacesResponse> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<ListNamespacesResponse>(`/vector/namespaces${buildQuery({ shard_id: req.shardId })}`,
                );
                // Namespace entries that arrive as info objects carry wire
                // enum strings; convert them to the SDK's numeric enums.
                return {
                    ...resp,
                    namespaces: (resp.namespaces ?? []).map(normalizeVectorEnumFields),
                };
            },
            getNamespaceInfo: async (req: GetNamespaceInfoRequest): Promise<NamespaceInfo> => {
                this.ensureConnected();
                const info = await this.fetchJSON<NamespaceInfo>(`/vector/namespace/info${buildQuery({
                        namespace: req.namespace,
                        shard_id: req.shardId,
                    })}`,
                );
                return normalizeVectorEnumFields(info);
            },
            upsertVector: async (req: UpsertVectorRequest): Promise<UpsertVectorResponse> => {
                this.ensureConnected();
                // The Go REST handler carries vector IDs as uint64 JSON
                // numbers; the SDK's string IDs are converted on the wire.
                return this.fetchJSON<UpsertVectorResponse>('/vector/upsert', {
                    method: 'POST',
                    ...jsonBody({ ...req, id: vectorIDToWire(req.id) }),
                });
            },
            getVector: async (req: GetVectorRequest): Promise<VectorData> => {
                this.ensureConnected();
                const vec = await this.fetchJSON<VectorData>(`/vector/get${buildQuery({
                        namespace: req.namespace,
                        id: req.id,
                        consistency: req.consistency,
                        shard_id: req.shardId,
                    })}`,
                );
                return normalizeVectorIDField(vec);
            },
            deleteVector: async (req: DeleteVectorRequest): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/vector/delete', {
                    method: 'POST',
                    ...jsonBody({ ...req, id: vectorIDToWire(req.id) }),
                });
            },
            batchUpsert: async (req: BatchUpsertRequest): Promise<BatchUpsertResponse> => {
                this.ensureConnected();
                // The wire answers {ids, versions, success, inserted_count}:
                // the upserted count is inserted_count, the rest failed.
                const resp = await this.fetchJSON<{ insertedCount?: number }>('/vector/batch/upsert',
                    {
                        method: 'POST',
                        ...jsonBody({
                            ...req,
                            vectors: req.vectors.map((v) => ({ ...v, id: vectorIDToWire(v.id) })),
                        }),
                    },
                );
                const succeeded = resp.insertedCount ?? 0;
                return { succeeded, failed: Math.max(0, req.vectors.length - succeeded) };
            },
            batchDeleteVectors: async (
                req: BatchDeleteVectorsRequest,
            ): Promise<BatchDeleteVectorsResponse> => {
                this.ensureConnected();
                // The wire answers {deleted_count, failed_ids, success}.
                const resp = await this.fetchJSON<{ deletedCount?: number; failedIds?: readonly (number | string)[] }>(
                    '/vector/batch/delete',
                    {
                        method: 'POST',
                        ...jsonBody({ ...req, ids: req.ids.map(vectorIDToWire) }),
                    },
                );
                const failedIds = resp.failedIds ?? [];
                return {
                    deleted: resp.deletedCount ?? 0,
                    failed: failedIds.length,
                    errors: failedIds.map((id) => ({ id: String(id), error: 'not deleted' })),
                };
            },
            listVectors: async (req: ListVectorsRequest): Promise<ListVectorsResponse> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<{
                    vectors?: VectorData[] | null;
                    nextCursor?: string;
                    totalCount?: number;
                }>(`/vector/list${buildQuery({
                        namespace: req.namespace,
                        limit: req.limit,
                        cursor: req.cursor,
                        shard_id: req.shardId,
                    })}`,
                );
                // The wire answers the namespace size as total_count.
                return {
                    vectors: (resp.vectors ?? []).map(normalizeVectorIDField),
                    nextCursor: resp.nextCursor || undefined,
                    total: resp.totalCount ?? 0,
                };
            },
            updateMetadata: async (req: UpdateMetadataRequest): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/vector/metadata', {
                    method: 'POST',
                    ...jsonBody({ ...req, id: vectorIDToWire(req.id) }),
                });
            },
            searchSimilar: async (
                req: SearchSimilarRequest,
            ): Promise<SearchSimilarResponse> => {
                this.ensureConnected();
                // The wire (vectorSearchSimilarRequest) reads query_vector
                // and answers the search time as query_duration.
                const { vector, ...rest } = req;
                const resp = await this.fetchJSON<WireSearchResponse>('/vector/search/similar',
                    { method: 'POST', ...jsonBody({ ...rest, queryVector: vector }) },
                );
                return searchResponseFromWire(resp);
            },
            searchByMetadata: async (
                req: SearchByMetadataRequest,
            ): Promise<SearchByMetadataResponse> => {
                this.ensureConnected();
                // The wire answers the match count as total_count.
                const resp = await this.fetchJSON<{ results?: VectorData[] | null; totalCount?: number }>(
                    '/vector/search/metadata',
                    { method: 'POST', ...jsonBody(req) },
                );
                const results = (resp.results ?? []).map(normalizeVectorIDField);
                return { results, total: resp.totalCount ?? results.length };
            },
            hybridSearch: async (
                req: HybridSearchRequest,
            ): Promise<HybridSearchResponse> => {
                this.ensureConnected();
                // The wire reads query_vector and metadata_filter.
                const resp = await this.fetchJSON<WireSearchResponse>('/vector/search/hybrid',
                    {
                        method: 'POST',
                        ...jsonBody({
                            namespace: req.namespace,
                            queryVector: req.vector,
                            k: req.k,
                            metadataFilter: req.metadataFilters,
                            consistency: req.consistency,
                            shardId: req.shardId,
                        }),
                    },
                );
                return searchResponseFromWire(resp);
            },
            searchByID: async (req: SearchByIDRequest): Promise<SearchSimilarResponse> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<WireSearchResponse>('/vector/search/by-id',
                    {
                        method: 'POST',
                        ...jsonBody({ ...req, id: vectorIDToWire(req.id) }),
                    },
                );
                return searchResponseFromWire(resp);
            },
            rebuildIndex: async (
                req: RebuildIndexRequest,
            ): Promise<RebuildIndexResponse> => {
                this.ensureConnected();
                // The wire answers {job_id, status, ..., timestamp, success}.
                const resp = await this.fetchJSON<WireRebuildIndexResponse>('/vector/index/rebuild',
                    { method: 'POST', ...jsonBody(req) },
                );
                return { jobId: resp.jobId, started: resp.success, timestamp: resp.timestamp };
            },
            getRebuildProgress: async (
                req: GetRebuildProgressRequest,
            ): Promise<RebuildProgress> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<WireRebuildProgress>(`/vector/index/rebuild/progress${buildQuery({
                        namespace: req.namespace,
                        job_id: req.jobId,
                        shard_id: req.shardId,
                    })}`,
                );
                return rebuildProgressFromWire(resp);
            },
            getIndexStats: async (req: GetIndexStatsRequest): Promise<IndexStats> => {
                this.ensureConnected();
                // The wire (vectorIndexStatsResponse) names the sizes
                // memory_usage_bytes and index_size_bytes.
                const stats = await this.fetchJSON<IndexStats & {
                    memoryUsageBytes?: number;
                    indexSizeBytes?: number;
                }>(`/vector/index/stats${buildQuery({
                        namespace: req.namespace,
                        shard_id: req.shardId,
                    })}`,
                );
                const { memoryUsageBytes, indexSizeBytes, ...rest } = stats;
                return normalizeVectorEnumFields({
                    ...rest,
                    memoryUsage: memoryUsageBytes ?? stats.memoryUsage ?? 0,
                    diskUsage: indexSizeBytes ?? stats.diskUsage ?? 0,
                });
            },
            compactNamespace: async (
                req: CompactNamespaceRequest,
            ): Promise<CompactNamespaceResponse> => {
                this.ensureConnected();
                // The wire names the job operation_id and reports success.
                const resp = await this.fetchJSON<WireCompactResponse>('/vector/compact',
                    { method: 'POST', ...jsonBody(req) },
                );
                return { jobId: resp.operationId, started: resp.success };
            },
            getCompactionProgress: async (
                req: GetCompactionProgressRequest,
            ): Promise<CompactionProgress> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<WireCompactionProgress>(`/vector/compact/progress${buildQuery({
                        namespace: req.namespace,
                        operation_id: req.jobId,
                        shard_id: req.shardId,
                    })}`,
                );
                return compactionProgressFromWire(resp);
            },
        };
    }

    get rag(): RAGClient | null {
        // The status mapping is docs/rag/api.md "Status and error mapping".
        // A 501 is a server built without a RAG service; a 404 on list is an
        // unregistered route, since list never answers 404 otherwise.
        const reason = (err: TransportError): string => err.cause?.message ?? err.message;
        return {
            ingestDocument: async (req: RAGIngestRequest): Promise<RAGIngestResponse> => {
                this.ensureConnected();
                try {
                    return await this.fetchJSON<RAGIngestResponse>('/v1/rag/ingest',
                        { method: 'POST', ...jsonBody(req) },
                    );
                } catch (err: unknown) {
                    if (err instanceof TransportError) {
                        switch (err.statusCode) {
                            case 400:
                            case 404:
                                throw new RAGIngestError(req.documentId, reason(err));
                            case 413:
                                throw new DocumentTooLargeError(req.documentId, reason(err));
                            case 501:
                                throw new NotImplementedError('rag.ingestDocument');
                        }
                    }
                    throw err;
                }
            },
            query: async (req: RAGQueryRequest): Promise<RAGQueryResponse> => {
                this.ensureConnected();
                try {
                    const resp = await this.fetchJSON<{ results?: RAGQueryResponse['results'] | null }>(
                        '/v1/rag/query', { method: 'POST', ...jsonBody(req) },
                    );
                    return { results: resp.results ?? [] };
                } catch (err: unknown) {
                    if (err instanceof TransportError) {
                        if (err.statusCode === 404) {
                            throw new NamespaceNotFoundError(req.namespace);
                        }
                        if (err.statusCode === 501) {
                            throw new NotImplementedError('rag.query');
                        }
                    }
                    throw err;
                }
            },
            listDocuments: async (req: RAGListDocumentsRequest): Promise<RAGListDocumentsResponse> => {
                this.ensureConnected();
                try {
                    const resp = await this.fetchJSON<{
                        documents?: RAGListDocumentsResponse['documents'] | null;
                        total?: number;
                    }>(`/v1/rag/documents${buildQuery({
                        namespace: req.namespace,
                        limit: req.limit,
                        offset: req.offset,
                    })}`);
                    return { documents: resp.documents ?? [], total: resp.total ?? 0 };
                } catch (err: unknown) {
                    if (err instanceof TransportError && (err.statusCode === 404 || err.statusCode === 501)) {
                        throw new NotImplementedError('rag.listDocuments');
                    }
                    throw err;
                }
            },
            deleteDocument: async (req: RAGDeleteDocumentRequest): Promise<RAGDeleteDocumentResponse> => {
                // docs/rag/api.md: POST /v1/rag/documents/delete with the JSON
                // body {"document_id", "namespace"} (ruling 1888, QR-12a (a)).
                this.ensureConnected();
                try {
                    const resp = await this.fetchJSON<{ documentId?: string; chunksRemoved?: number }>(
                        '/v1/rag/documents/delete',
                        { method: 'POST', ...jsonBody({ documentId: req.documentId, namespace: req.namespace }) },
                    );
                    return {
                        documentId: resp.documentId ?? req.documentId,
                        chunksRemoved: resp.chunksRemoved ?? 0,
                    };
                } catch (err: unknown) {
                    if (err instanceof TransportError) {
                        if (err.statusCode === 404) {
                            throw new RAGDocumentNotFoundError(req.documentId);
                        }
                        if (err.statusCode === 501) {
                            throw new NotImplementedError('rag.deleteDocument');
                        }
                    }
                    throw err;
                }
            },
        };
    }

    // -----------------------------------------------------------------------
    // Users
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get users(): UserClient {
        return {
            create: async (req: CreateUserRequest): Promise<User> => {
                this.ensureConnected();
                return this.fetchJSON<User>('/users', {
                    method: 'POST',
                    ...jsonBody(req),
                });
            },
            get: async (id: string): Promise<User> => {
                this.ensureConnected();
                return this.fetchJSON<User>(`/users/${encodeURIComponent(id)}`,
                );
            },
            update: async (req: UpdateUserRequest): Promise<User> => {
                this.ensureConnected();
                return this.fetchJSON<User>(`/users/${encodeURIComponent(req.id)}`,
                    { method: 'PUT', ...jsonBody(req) },
                );
            },
            delete: async (id: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/users/${encodeURIComponent(id)}`,
                    { method: 'DELETE' },
                );
            },
            list: async (req: ListUsersRequest): Promise<ListUsersResponse> => {
                this.ensureConnected();
                return this.fetchJSON<ListUsersResponse>(`/users/list${buildQuery({
                        tenantID: req.tenantId,
                        page: req.page,
                        pageSize: req.pageSize,
                    })}`,
                );
            },
            enable: async (id: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/users/${encodeURIComponent(id)}/enable`,
                    { method: 'POST' },
                );
            },
            disable: async (id: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/users/${encodeURIComponent(id)}/disable`,
                    { method: 'POST' },
                );
            },
            activatePending: async (id: string): Promise<User> => {
                this.ensureConnected();
                return this.fetchJSON<User>(`/users/${encodeURIComponent(id)}/activate`,
                    { method: 'POST' },
                );
            },
            suspend: async (id: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/users/${encodeURIComponent(id)}/suspend`,
                    { method: 'POST' },
                );
            },
            unsuspend: async (id: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/users/${encodeURIComponent(id)}/unsuspend`,
                    { method: 'POST' },
                );
            },
            getUserByUsername: async (username: string, tenantId?: string): Promise<User> => {
                this.ensureConnected();
                return this.fetchJSON<User>(`/users/by-username/${encodeURIComponent(username)}${buildQuery({
                        tenantID: tenantId,
                    })}`,
                );
            },
            getUserByEmail: async (email: string, tenantId?: string): Promise<User> => {
                this.ensureConnected();
                return this.fetchJSON<User>('/users/lookup', {
                    method: 'POST',
                    ...jsonBody({ email, ...(tenantId ? { tenantId } : {}) }),
                });
            },
            getUserByCertThumbprint: async (thumbprint: string): Promise<User> => {
                this.ensureConnected();
                return this.fetchJSON<User>(`/users/by-cert-thumbprint/${encodeURIComponent(thumbprint)}`,
                );
            },
            addCertBinding: async (
                userId: string,
                thumbprint: string,
                notAfterUnix?: number,
            ): Promise<User> => {
                this.ensureConnected();
                return this.fetchJSON<User>(`/users/${encodeURIComponent(userId)}/cert-bindings`,
                    { method: 'POST', ...jsonBody({ thumbprint, notAfterUnix }) },
                );
            },
            removeCertBinding: async (
                userId: string,
                thumbprint: string,
            ): Promise<User> => {
                this.ensureConnected();
                return this.fetchJSON<User>(
                    `/users/${encodeURIComponent(userId)}/cert-bindings/${encodeURIComponent(thumbprint)}`,
                    { method: 'DELETE' },
                );
            },
        };
    }

    // -----------------------------------------------------------------------
    // Invitations
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get invitations(): InvitationClient {
        return {
            invite: async (req: InviteUserRequest): Promise<Invitation> => {
                this.ensureConnected();
                // roleIDs/keyPinFingerprint are literal camelCase on the wire
                // (sdk/go/transport.InviteUserRequest); see issueCert's note
                // under Certs below -- jsonBody()'s deepCamelToSnake would
                // mangle them.
                return this.fetchJSON<Invitation>('/users/invite', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(req),
                });
            },
            redeem: async (
                req: RedeemInvitationRequest,
                _options?: RedeemInvitationOptions,
            ): Promise<EnrolledCert> => {
                // UNAUTHENTICATED by design: no ensureConnected() guard. This
                // client is already configured with one server (the
                // constructor's baseUrl), so _options -- which names where to
                // redeem for a transport with no prior connection -- does not
                // apply here; see RedeemInvitationOptions.
                return this.fetchSecretJSON<EnrolledCert>('/invitations/redeem', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(req),
                }, Boolean(req.token));
            },
        };
    }

    // -----------------------------------------------------------------------
    // Roles
    // -----------------------------------------------------------------------

    /**
     * IAM group management over REST. Removing the Security Officer role
     * from a group, or deleting a group that carries it, is refused unless
     * the caller is the tenant's Security Officer.
     */
    get groups(): GroupClient {
        return {
            create: async (req: CreateGroupRequest): Promise<Group> => {
                this.ensureConnected();
                return groupFromWire(await this.fetchJSON<GroupWire>('/groups', {
                    method: 'POST',
                    ...wireBody(createGroupWire(req)),
                }));
            },
            get: async (id: string): Promise<Group> => {
                this.ensureConnected();
                return groupFromWire(await this.fetchJSON<GroupWire>(
                    `/groups/${encodeURIComponent(id)}`,
                ));
            },
            getByName: async (name: string, tenantId?: string): Promise<Group> => {
                this.ensureConnected();
                return groupFromWire(await this.fetchJSON<GroupWire>(`/groups/by-name${buildQuery({
                    tenantID: tenantId,
                    name,
                })}`));
            },
            update: async (req: UpdateGroupRequest): Promise<Group> => {
                this.ensureConnected();
                return groupFromWire(await this.fetchJSON<GroupWire>(
                    `/groups/${encodeURIComponent(req.id)}`,
                    { method: 'PUT', ...wireBody(updateGroupWire(req)) },
                ));
            },
            delete: async (id: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/groups/${encodeURIComponent(id)}`,
                    { method: 'DELETE' },
                );
            },
            list: async (req?: ListGroupsRequest): Promise<ListGroupsResponse> => {
                this.ensureConnected();
                return groupPageFromWire(await this.fetchJSON<ListGroupsWire>(`/groups/list${buildQuery({
                    tenantID: req?.tenantId,
                    page: req?.page,
                    pageSize: req?.pageSize,
                })}`));
            },
            addMember: async (groupId: string, userId: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/groups/members/add', {
                    method: 'POST',
                    ...wireBody({ userID: userId, groupID: groupId }),
                });
            },
            removeMember: async (groupId: string, userId: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/groups/members/remove', {
                    method: 'POST',
                    ...wireBody({ userID: userId, groupID: groupId }),
                });
            },
            members: async (groupId: string): Promise<readonly GroupMember[]> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<{ members?: readonly GroupMemberWire[] | null }>(
                    `/groups/members${buildQuery({ groupID: groupId })}`,
                );
                return (resp.members ?? []).map(groupMemberFromWire);
            },
        };
    }

    /**
     * A user's authentication factors. Bodies are read and written as text so
     * user_id, a Snowflake above 2^53 that the handlers send as a bare
     * number, keeps every digit; metadata keys are never re-cased.
     */
    get authFactors(): UserAuthFactorClient {
        const jsonBody = (wire: Record<string, unknown>): RequestInit => ({
            headers: { 'Content-Type': 'application/json' },
            body: userIdToWireNumber(wire),
        });
        return {
            add: async (req: AddUserAuthFactorRequest): Promise<AddUserAuthFactorResult> => {
                this.ensureConnected();
                return addUserAuthFactorResultFromWire(parseUserIdAsString<AddUserAuthFactorWireResult>(
                    await this.fetchText('/v1/users/factors', {
                        method: 'POST',
                        ...jsonBody(addUserAuthFactorWire(req)),
                    }),
                ));
            },
            list: async (userId: string): Promise<UserAuthFactorList> => {
                this.ensureConnected();
                return userAuthFactorListFromWire(parseUserIdAsString<UserAuthFactorListWire>(
                    await this.fetchText(`/v1/users/factors/list${buildQuery({ user_id: userId })}`),
                ));
            },
            get: async (factorId: string): Promise<UserAuthFactor> => {
                this.ensureConnected();
                return userAuthFactorFromWire(parseUserIdAsString<UserAuthFactorEnvelopeWire>(
                    await this.fetchText(`/v1/users/factors/${encodeURIComponent(factorId)}`),
                ).factor);
            },
            remove: async (factorId: string, opts?: { readonly force?: boolean }): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(
                    `/v1/users/factors/${encodeURIComponent(factorId)}${buildQuery({ force: opts?.force ? true : undefined })}`,
                    { method: 'DELETE' },
                );
            },
            rotate: async (req: RotateUserAuthFactorRequest): Promise<UserAuthFactor> => {
                this.ensureConnected();
                return userAuthFactorFromWire(parseUserIdAsString<RotateUserAuthFactorWireResult>(
                    await this.fetchText('/v1/users/factors/rotate', {
                        method: 'POST',
                        ...jsonBody(rotateUserAuthFactorWire(req)),
                    }),
                ).new_factor);
            },
            relabel: async (factorId: string, label: string): Promise<UserAuthFactor> => {
                this.ensureConnected();
                return userAuthFactorFromWire(parseUserIdAsString<UserAuthFactorEnvelopeWire>(
                    await this.fetchText(`/v1/users/factors/${encodeURIComponent(factorId)}/label`, {
                        method: 'PUT',
                        ...jsonBody({ label }),
                    }),
                ).factor);
            },
        };
    }

    /** @inheritdoc */
    get roles(): RoleClient {
        return {
            create: async (req: CreateRoleRequest): Promise<Role> => {
                this.ensureConnected();
                return this.fetchJSON<Role>('/roles', {
                    method: 'POST',
                    ...jsonBody(req),
                });
            },
            get: async (id: string): Promise<Role> => {
                this.ensureConnected();
                return this.fetchJSON<Role>(`/roles/${encodeURIComponent(id)}`,
                );
            },
            update: async (req: UpdateRoleRequest): Promise<Role> => {
                this.ensureConnected();
                return this.fetchJSON<Role>(`/roles/${encodeURIComponent(req.id)}`,
                    { method: 'PUT', ...jsonBody(req) },
                );
            },
            delete: async (id: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/roles/${encodeURIComponent(id)}`,
                    { method: 'DELETE' },
                );
            },
            list: async (req: ListRolesRequest): Promise<ListRolesResponse> => {
                this.ensureConnected();
                return this.fetchJSON<ListRolesResponse>(`/roles/list${buildQuery({
                        tenantID: req.tenantId,
                        page: req.page,
                        pageSize: req.pageSize,
                    })}`,
                );
            },
            assign: async (userId: string, roleId: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/roles/assign', {
                    method: 'POST',
                    ...jsonBody({ userId, roleId }),
                });
            },
            unassign: async (userId: string, roleId: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/roles/unassign', {
                    method: 'POST',
                    ...jsonBody({ userId, roleId }),
                });
            },
            authorize: async (req: AuthorizeRequest): Promise<AuthorizeDecision> => {
                this.ensureConnected();
                const body: {
                    identity?: { subject: string; tenant_id: string; roles?: readonly string[] };
                    resource: string;
                    action: string;
                } = { resource: req.resource, action: req.action };
                if (req.identity) {
                    body.identity = {
                        subject: req.identity.subject,
                        tenant_id: req.identity.tenant_id,
                        ...(req.identity.roles && req.identity.roles.length > 0
                            ? { roles: req.identity.roles }
                            : {}),
                    };
                }
                const decision = await this.fetchJSON<AuthorizeDecision>('/permissions/authorize', {
                    method: 'POST',
                    ...jsonBody(body),
                });
                return decision.reason
                    ? { allowed: decision.allowed === true, reason: decision.reason }
                    : { allowed: decision.allowed === true };
            },
            listPermissions: async (): Promise<ListPermissionsResponse> => {
                this.ensureConnected();
                return this.fetchJSON<ListPermissionsResponse>('/permissions',
                );
            },
            reconcileBuiltIn: async (tenantId?: string): Promise<ReconcileRolesResponse> => {
                this.ensureConnected();
                const wire = await this.fetchJSON<ReconcileRolesWire>('/roles/reconcile', {
                    method: 'POST',
                    ...jsonBody(tenantId ? { tenantId } : {}),
                });
                return reconcileRolesFromWire(wire);
            },
            reconcileBuiltInAllTenants: async (): Promise<ReconcileAllTenantsRolesResponse> => {
                this.ensureConnected();
                const wire = await this.fetchJSON<ReconcileAllTenantsRolesWire>(
                    '/roles/reconcile/all-tenants',
                    { method: 'POST', ...jsonBody({}) },
                );
                return reconcileAllTenantsRolesFromWire(wire);
            },
            listOwnPermissions: async (): Promise<PermissionInfo[]> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<{ permissions?: PermissionInfo[] | null }>(
                    '/permissions/own',
                );
                return resp.permissions ?? [];
            },
        };
    }

    // -----------------------------------------------------------------------
    // Certs
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get certs(): CertClient {
        return {
            issueCert: async (req: IssueCertRequest): Promise<EnrolledCert> => {
                this.ensureConnected();
                // The Go wire tags for this family of requests (csrPEM, certPEM,
                // chainPEM, userID, tenantID, notAfter) are literal camelCase with
                // all-caps acronyms, NOT the SDK's usual snake_case-on-the-wire
                // convention (sdk/go/transport/auth_types.go IssueCertRequest).
                // jsonBody()'s deepCamelToSnake would mangle "csrPEM" into
                // "csr_p_e_m", so send the body verbatim instead.
                return this.fetchJSON<EnrolledCert>('/certs/issue', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(req),
                });
            },
            enrollCert: async (req: EnrollCertRequest): Promise<EnrolledCert> => {
                this.ensureConnected();
                // Same literal-camelCase wire contract as issueCert above.
                return this.fetchJSON<EnrolledCert>('/certs/enroll', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(req),
                });
            },
            issueCertWithLocalKey: async (_username: string, _ttl?: string): Promise<IssuedCertWithKey> => {
                throw new DesktopOnlyError('certs.issueCertWithLocalKey');
            },
            export: async (req: ExportCertRequest): Promise<ExportCertResponse> => {
                this.ensureConnected();
                // Built locally, never posted: no node has a PKCS#12 route,
                // because a private key must not be sent to a server to be
                // packaged (docs/certificate-authority/api.md). The Go CLI
                // (`qrdb ca export-bundle`) and the desktop binding do the
                // same in-process.
                return { pkcs12: await encodePKCS12Base64(req.certPEM, req.keyPEM, req.passphrase) };
            },
            revoke: async (serial: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid('/certs/revoke', {
                    method: 'POST',
                    ...jsonBody({ serial }),
                });
            },
            list: async (tenantId: string): Promise<ListCertsResponse> => {
                this.ensureConnected();
                return this.fetchJSON<ListCertsResponse>(`/certs/list${buildQuery({ tenantID: tenantId })}`,
                );
            },
            putDelegationPolicy: async (req: DelegationPolicyRequest): Promise<DelegationPolicy> => {
                this.ensureConnected();
                // Literal wire tags (principal, scope, ttl; tenantID on the
                // answer), sent verbatim like issueCert above.
                return this.fetchJSON<DelegationPolicy>('/certs/delegate/policies', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ principal: req.principal, scope: req.scope, ttl: req.ttl ?? '' }),
                });
            },
            listDelegationPolicies: async (): Promise<DelegationPolicy[]> => {
                this.ensureConnected();
                const out = await this.fetchJSON<{ policies?: DelegationPolicy[] | null }>('/certs/delegate/policies');
                return out.policies ?? [];
            },
            deleteDelegationPolicy: async (principal: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/certs/delegate/policies/${encodeURIComponent(principal)}`, {
                    method: 'DELETE',
                });
            },
        };
    }

    // -----------------------------------------------------------------------
    // Database
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get database(): DatabaseClient {
        return {
            create: async (req: CreateDatabaseRequest): Promise<DatabaseInfo> => {
                this.ensureConnected();
                // A REST client creates the database on the server it talks
                // to: that is an embedded database of that server. A remote
                // mode or a connection to another server is a desktop-side
                // registration this transport cannot make, so it is refused
                // before anything is sent rather than created embedded.
                if (req.mode !== undefined && req.mode !== '' && req.mode !== 'embedded') {
                    throw new UnsupportedOptionError('database.create', 'mode',
                        `mode "${req.mode}" is not served over REST; only an embedded database can be created`);
                }
                if (req.connection !== undefined) {
                    throw new UnsupportedOptionError('database.create', 'connection',
                        'a remote connection is not served over REST; only an embedded database can be created');
                }
                // "embedded" is the only mode left and the server's create
                // request has no mode field (its strict decoder refuses an
                // unknown one).
                const { mode: _mode, ...wire } = req;
                return this.fetchSecretJSON<DatabaseInfo>('/v1/databases', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(wire),
                }, Boolean(req.barrier?.secret) || raftSecret(req.raft));
            },
            get: async (name: string): Promise<DatabaseInfo> => {
                this.ensureConnected();
                return this.fetchJSON<DatabaseInfo>(`/v1/databases/${encodeURIComponent(name)}`,
                );
            },
            list: async (): Promise<DatabaseInfo[]> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<{ databases: DatabaseInfo[] }>('/v1/databases/list',
                );
                return resp.databases;
            },
            drop: async (name: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/v1/databases/${encodeURIComponent(name)}`,
                    { method: 'DELETE' },
                );
            },
            updateProtocol: async (name: string, protocol: DatabaseProtocolConfig): Promise<DatabaseInfo> => {
                this.ensureConnected();
                return this.fetchJSON<DatabaseInfo>(`/v1/databases/${encodeURIComponent(name)}/protocol`,
                    {
                        method: 'PATCH',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({
                            mysql: protocol.mysql ?? false,
                            postgresql: protocol.postgresql ?? false,
                        }),
                    },
                );
            },
            updateEtcd: async (name: string, etcd: DatabaseEtcdProtocolInfo): Promise<DatabaseInfo> => {
                this.ensureConnected();
                return this.fetchJSON<DatabaseInfo>(`/v1/databases/${encodeURIComponent(name)}/etcd`,
                    {
                        method: 'PATCH',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({
                            enabled: etcd.enabled,
                            listenAddr: etcd.listenAddr,
                            ...(etcd.advertiseClientUrls === undefined || etcd.advertiseClientUrls.length === 0
                                ? {}
                                : { advertiseClientUrls: etcd.advertiseClientUrls }),
                        }),
                    },
                );
            },
            seal: async (name: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/v1/databases/${encodeURIComponent(name)}/seal`, { method: 'POST' });
            },
            unseal: async (name: string, secret: string): Promise<void> => {
                this.ensureConnected();
                // The server takes `secret` as a JSON string, the passphrase as
                // typed (not base64, unlike /v1/barrier/unseal); 204 No Content.
                // A passphrase goes only over https and never follows a
                // redirect, as the node and tenant unseal.
                await this.fetchSecretVoid(`/v1/databases/${encodeURIComponent(name)}/unseal`,
                    { method: 'POST', ...jsonBody({ secret }) },
                    secret !== '',
                );
            },
            updateSQL: async (name: string, sql?: DatabaseSQLConfig): Promise<DatabaseInfo> => {
                this.ensureConnected();
                const req: UpdateDatabaseSQLRequest = sql === undefined ? {} : { sql };
                return this.fetchJSON<DatabaseInfo>(`/v1/databases/${encodeURIComponent(name)}/sql`,
                    {
                        method: 'PATCH',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify(req),
                    },
                );
            },
            updateCompaction: async (name: string, compaction?: DatabaseCompactionConfig): Promise<DatabaseInfo> => {
                this.ensureConnected();
                const req: UpdateDatabaseCompactionRequest = compaction === undefined ? {} : { compaction };
                return this.fetchJSON<DatabaseInfo>(`/v1/databases/${encodeURIComponent(name)}/compaction`,
                    {
                        method: 'PATCH',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify(req),
                    },
                );
            },
            updateRaft: async (name: string, raft: DatabaseRaftConfig): Promise<DatabaseInfo> => {
                this.ensureConnected();
                return this.fetchSecretJSON<DatabaseInfo>(`/v1/databases/${encodeURIComponent(name)}/raft`,
                    {
                        method: 'PATCH',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify(raft),
                    },
                    raftSecret(raft),
                );
            },
            updateBarrier: async (name: string, barrier: DatabaseBarrierConfig): Promise<DatabaseInfo> => {
                this.ensureConnected();
                return this.fetchJSON<DatabaseInfo>(`/v1/databases/${encodeURIComponent(name)}/barrier`,
                    {
                        method: 'PATCH',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify(barrier),
                    },
                );
            },
            barrierStatus: async (name: string): Promise<DatabaseBarrierStatus> => {
                this.ensureConnected();
                return normalizeDatabaseBarrierStatus(await this.fetchJSON<DatabaseBarrierStatus>(
                    `/v1/databases/${encodeURIComponent(name)}/barrier/status`,
                ));
            },
            updateConnection: async (name: string, connection: DatabaseConnectionConfig): Promise<DatabaseInfo> => {
                this.ensureConnected();
                return this.fetchJSON<DatabaseInfo>(`/v1/databases/${encodeURIComponent(name)}/connection`,
                    {
                        method: 'PATCH',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify(connection),
                    },
                );
            },
            scale: async (name: string, targetReplicas: number): Promise<DatabaseInfo> => {
                this.ensureConnected();
                return this.fetchJSON<DatabaseInfo>(`/v1/databases/${encodeURIComponent(name)}/scale`,
                    {
                        method: 'PATCH',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ target_replicas: targetReplicas }),
                    },
                );
            },
        };
    }

    // -----------------------------------------------------------------------
    // Collection
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get collection(): CollectionClient {
        return {
            create: async (req: CreateCollectionRequest): Promise<CollectionInfo> => {
                this.ensureConnected();
                return this.fetchWireJSON<CollectionInfo>('/v1/collections', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(req),
                });
            },
            get: async (database: string, name: string): Promise<CollectionInfo> => {
                this.ensureConnected();
                return this.fetchWireJSON<CollectionInfo>(`/v1/collections/${encodeURIComponent(database)}/${encodeURIComponent(name)}`,
                );
            },
            list: async (database: string): Promise<CollectionInfo[]> => {
                this.ensureConnected();
                const resp = await this.fetchWireJSON<ListCollectionsResponse>(`/v1/collections/list${buildQuery({ database })}`,
                );
                return resp.collections as CollectionInfo[];
            },
            drop: async (database: string, name: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/v1/collections/${encodeURIComponent(database)}/${encodeURIComponent(name)}`,
                    { method: 'DELETE' },
                );
            },
            insertDocument: async (req: InsertDocumentRequest): Promise<InsertDocumentResponse> => {
                this.ensureConnected();
                return this.fetchWireJSON<InsertDocumentResponse>(`/v1/collections/${encodeURIComponent(req.database)}/${encodeURIComponent(req.collection)}/documents`,
                    {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ document: req.document }),
                    },
                );
            },
            getDocument: async (
                database: string,
                collection: string,
                id: string,
            ): Promise<DocumentResponse> => {
                this.ensureConnected();
                return this.fetchWireJSON<DocumentResponse>(`/v1/collections/${encodeURIComponent(database)}/${encodeURIComponent(collection)}/documents/${encodeURIComponent(String(id))}`,
                );
            },
            updateDocument: async (req: UpdateDocumentRequest): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/v1/collections/${encodeURIComponent(req.database)}/${encodeURIComponent(req.collection)}/documents/${encodeURIComponent(String(req.id))}`,
                    {
                        method: 'PUT',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ document: req.document }),
                    },
                );
            },
            deleteDocument: async (
                database: string,
                collection: string,
                id: string,
            ): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/v1/collections/${encodeURIComponent(database)}/${encodeURIComponent(collection)}/documents/${encodeURIComponent(String(id))}`,
                    { method: 'DELETE' },
                );
            },
            listDocuments: async (req: ListDocumentsRequest): Promise<ListDocumentsResponse> => {
                this.ensureConnected();
                return this.fetchWireJSON<ListDocumentsResponse>(`/v1/collections/${encodeURIComponent(req.database)}/${encodeURIComponent(req.collection)}/documents${buildQuery({
                        page_size: req.page_size,
                        page_token: req.page_token,
                    })}`,
                );
            },
        };
    }

    // -----------------------------------------------------------------------
    // SQL
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get sql(): SQLClient {
        return {
            query: async (query: string, database: string): Promise<SQLQueryResult> => {
                this.ensureConnected();
                // Each row is keyed by column name, so it is read as sent; the
                // answer's own fields are camelCase on the wire already.
                return this.fetchRawJSON<SQLQueryResult>('/sql/query', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ query, database }),
                });
            },
        };
    }

    // -----------------------------------------------------------------------
    // Seal
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get seal(): SealClient {
        return {
            initialize: async (secret: string): Promise<void> => {
                this.ensureConnected();
                // Passphrase (or none, when secret is "") barrier bootstrap.
                // The wire field is `[]byte` on the server so the caller can
                // zeroize it there; a `[]byte` is base64 in REST JSON, which is
                // the same convention `[]byte` fields use everywhere else in
                // this SDK. The SDK-facing argument stays plaintext.
                await this.fetchSecretVoid('/v1/barrier/initialize', {
                    method: 'POST',
                    ...jsonBody({ secret: encodeBase64Utf8(secret) }),
                }, secret !== '');
            },
            initializeShamir: async (req: ShamirInitializeRequest): Promise<BootstrapResult> => {
                this.ensureConnected();
                // The unseal key is split to the enrolled holders and each
                // share sealed to its holder; the response is share-free.
                interface ShamirInitResponse {
                    readonly threshold: number;
                    readonly totalShares: number;
                    readonly shareCount: number;
                }
                const init = await this.fetchSecretJSON<ShamirInitResponse>('/v1/barrier/shamir/initialize',
                    { method: 'POST', ...jsonBody(req) },
                    Boolean(req.soPin || req.userPin),
                );
                // A Shamir root token needs a holder quorum, so none is minted
                // here.
                return { rootToken: '', threshold: init.threshold, shareCount: init.shareCount };
            },
            unseal: async (secret: string): Promise<UnsealProgress> => {
                this.ensureConnected();
                // Credential strategies only: a Shamir barrier opens through a
                // holder quorum, and the server refuses this request for it.
                // base64 on the wire; see initialize.
                await this.fetchSecretVoid('/v1/barrier/unseal', {
                    method: 'POST',
                    ...jsonBody({ secret: encodeBase64Utf8(secret) }),
                }, secret !== '');
                return { sealed: false, sharesProvided: 0, sharesRequired: 0 };
            },
            changePassphrase: async (current: string, next: string, soPin?: string): Promise<void> => {
                this.ensureConnected();
                // Both passphrases are base64 on the wire, as unseal's secret.
                // The PIN goes twice, as the Go REST client sends it: the
                // authorization middleware reads X-QRDB-SO-PIN, and the
                // handler's own SO gate reads the body's so_pin. Those
                // credentials go only over https and never follow a redirect.
                const current64 = encodeBase64Utf8(current);
                const next64 = encodeBase64Utf8(next);
                if (soPin === undefined || soPin === '') {
                    await this.fetchSecretVoid('/v1/barrier/change-passphrase', {
                        method: 'POST',
                        ...jsonBody({ current: current64, next: next64 }),
                    });
                    return;
                }
                const body = jsonBody({ current: current64, next: next64, so_pin: soPin });
                await this.fetchSecretVoid('/v1/barrier/change-passphrase', {
                    method: 'POST',
                    ...body,
                    headers: { ...(body.headers as Record<string, string>), 'X-QRDB-SO-PIN': soPin },
                });
            },
            seal: async (soPin?: string): Promise<void> => {
                this.ensureConnected();
                // The server's SO gate reads so_pin; without a PIN the body
                // stays empty, which the server accepts when none is set.
                // A PIN goes only over https and never follows a redirect.
                if (soPin === undefined || soPin === '') {
                    await this.fetchVoid('/v1/barrier/seal', { method: 'POST' });
                    return;
                }
                await this.fetchSecretVoid('/v1/barrier/seal', { method: 'POST', ...jsonBody({ so_pin: soPin }) });
            },
            status: async (): Promise<SealStatus> => {
                this.ensureConnected();
                interface BarrierStatusResponse {
                    readonly sealed: boolean;
                    // A sealed node answers this and sealed, nothing else.
                    readonly initialized: boolean;
                    readonly strategy: string;
                    readonly hardwareBacked: boolean;
                    readonly initializedAt?: string;
                    // Shamir scheme, present only for strategy === "shamir".
                    readonly shamirThreshold?: number;
                    readonly shamirTotal?: number;
                    // The node barrier's cluster seal state; camel-cased by fetchJSON.
                    readonly clusterSeal?: ClusterSeal;
                    // The node barrier's cluster migration while one is in progress.
                    readonly clusterMigration?: ClusterMigration;
                    // True on a node started with seal.enabled: false.
                    readonly sealDisabled?: boolean;
                }
                try {
                    const resp = await this.fetchJSON<BarrierStatusResponse>('/v1/barrier/status',
                    );
                    return {
                        sealed: resp.sealed,
                        initialized: resp.initialized === true,
                        strategy: resp.strategy ?? '',
                        // For Shamir the server reports the M-of-N scheme; other
                        // strategies have no shares. Quorum progress belongs to
                        // an open round, not to the status.
                        sharesRequired: resp.shamirThreshold ?? 0,
                        sharesProvided: 0,
                        sharesTotal: resp.shamirTotal ?? 0,
                        ...(resp.clusterSeal ? { clusterSeal: resp.clusterSeal } : {}),
                        ...(resp.clusterMigration ? { clusterMigration: resp.clusterMigration } : {}),
                        ...(resp.sealDisabled === true ? { sealDisabled: true } : {}),
                    };
                } catch (err: unknown) {
                    if (err instanceof TransportError && err.statusCode === 404) {
                        // Barrier service not configured on this server.
                        return {
                            sealed: false,
                            initialized: false,
                            strategy: 'none',
                            sharesRequired: 0,
                            sharesProvided: 0,
                            sharesTotal: 0,
                        };
                    }
                    throw err;
                }
            },
            clusterUnseal: async (): Promise<ClusterSeal> => {
                this.ensureConnected();
                return this.fetchJSON<ClusterSeal>('/v1/barrier/cluster-unseal', { method: 'POST' });
            },
            enableEncryption: async (req: EnableEncryptionRequest): Promise<EnableEncryptionResponse> => {
                this.ensureConnected();
                // Build the snake_case payload, omitting empty/zero optional
                // fields so the server's `omitempty` tags see exactly what the
                // caller set (e.g. an absent tenant_id selects the system scope).
                const payload: Record<string, unknown> = { strategy: req.strategy };
                if (req.tenantId) payload.tenant_id = req.tenantId;
                if (req.mechanism) payload.mechanism = req.mechanism;
                if (req.availability) payload.availability = req.availability;
                // base64 on the wire; the server field is `[]byte` so it can
                // be zeroized. See seal.initialize.
                if (req.passphrase) payload.passphrase = encodeBase64Utf8(req.passphrase);
                if (req.shamirThreshold) payload.shamir_threshold = req.shamirThreshold;
                if (req.shamirTotal) payload.shamir_total = req.shamirTotal;
                return this.fetchSecretJSON<EnableEncryptionResponse>('/v1/barrier/enable-encryption',
                    { method: 'POST', ...jsonBody(payload) },
                    Boolean(req.passphrase),
                );
            },
            generateRecoveryKeys: async (req: RecoveryKeysGenerateRequest): Promise<RecoveryKeysInfo> => {
                this.ensureConnected();
                // The handler reads threshold, policy and so_pin from the
                // body; an empty policy or PIN is omitted, as the Go client's
                // omitempty does. The PIN goes twice, as the Go REST client
                // sends it: the SO middleware reads X-QRDB-SO-PIN, the
                // handler's own SO gate the body's so_pin. The response is
                // share-free.
                const payload: Record<string, unknown> = { threshold: req.threshold };
                if (req.policy) payload.policy = req.policy;
                if (!req.soPin) {
                    return this.fetchJSON<RecoveryKeysInfo>('/v1/barrier/recovery/generate',
                        { method: 'POST', ...jsonBody(payload) });
                }
                payload.so_pin = req.soPin;
                const body = jsonBody(payload);
                return this.fetchSecretJSON<RecoveryKeysInfo>('/v1/barrier/recovery/generate', {
                    method: 'POST',
                    ...body,
                    headers: { ...(body.headers as Record<string, string>), 'X-QRDB-SO-PIN': req.soPin },
                });
            },
            recoveryStatus: async (): Promise<RecoveryKeyStatus> => {
                this.ensureConnected();
                const resp = await this.fetchJSON<{ readonly hasKeys?: boolean }>('/v1/barrier/recovery/status');
                return { hasKeys: resp.hasKeys === true };
            },
            deleteRecoveryKeys: async (soPin?: string): Promise<void> => {
                this.ensureConnected();
                // Deletion is seal:generate_recovery, so the SO middleware
                // gates it on X-QRDB-SO-PIN as it gates generation; the PIN
                // goes only over https and never follows a redirect.
                if (soPin === undefined || soPin === '') {
                    await this.fetchVoid('/v1/barrier/recovery', { method: 'DELETE' });
                    return;
                }
                await this.fetchSecretVoid('/v1/barrier/recovery', {
                    method: 'DELETE',
                    headers: { 'X-QRDB-SO-PIN': soPin },
                });
            },
        };
    }

    // -----------------------------------------------------------------------
    // Ceremony
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get ceremony(): CeremonyClient {
        return {
            initialize: async (req: CeremonyInitializeRequest): Promise<CeremonyInitializeResponse> => {
                this.ensureConnected();
                // officers is rendered field by field via
                // ceremonyOfficerWire, not through jsonBody's deep
                // camelCase->snake_case conversion: a factor's params
                // belong to the factor and must never be re-cased (see
                // ceremonyOfficerWire, holderEnrolmentWire). Every other
                // field here is flat, so deepCamelToSnake is exactly what
                // the server's `omitempty` tags expect for them. secret is
                // the remaining field needing a VALUE transform, not just
                // a key one: base64 on the wire, since the server field is
                // `[]byte` so it can be zeroized (see seal.initialize).
                const { officers, secret, ...flat } = req;
                const body = deepCamelToSnake(flat) as Record<string, unknown>;
                if (secret) body.secret = encodeBase64Utf8(secret);
                if (officers && officers.length > 0) {
                    body.officers = officers.map(ceremonyOfficerWire);
                }
                const resp = await this.fetchSecretJSON<CeremonyInitializeResponse>('/v1/ceremony/initialize',
                    { method: 'POST', ...wireBody(body) },
                    Boolean(req.soPin || req.userPin || req.secret),
                );
                // admin_key_pem is base64 on the wire for the same reason
                // secret is on the way in; decoded back to plain PEM text
                // here so the caller never deals with base64 either way.
                return resp.adminKeyPem
                    ? { ...resp, adminKeyPem: decodeBase64Utf8(resp.adminKeyPem) }
                    : resp;
            },
            status: async (): Promise<CeremonyStatusResponse> => {
                this.ensureConnected();
                return this.fetchJSON<CeremonyStatusResponse>('/v1/ceremony/status');
            },
            signCSR: async (req: CeremonySignCSRRequest): Promise<CeremonySignCSRResponse> => {
                this.ensureConnected();
                return this.fetchSecretJSON<CeremonySignCSRResponse>('/v1/ceremony/sign-csr',
                    { method: 'POST', ...jsonBody(req) },
                    Boolean(req.soPin),
                );
            },
        };
    }

    // -----------------------------------------------------------------------
    // Share-holder administration
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get officers(): OfficerClient {
        const tenantPath = (tenantId: string, rest: string): string =>
            `/v1/tenants/${encodeURIComponent(tenantId)}/barrier${rest}`;
        const databasePath = (database: string, rest: string): string =>
            `/v1/databases/${encodeURIComponent(database)}/barrier${rest}`;
        const list = async (path: string): Promise<OfficerStatus[]> => {
            interface ListResponse { readonly officers?: OfficerStatus[] }
            const resp = await this.fetchJSON<ListResponse>(path);
            return (resp.officers ?? []).map(normalizeOfficerStatus);
        };
        return {
            registerOfficer: async (req: OfficerRegisterRequest): Promise<OfficerRegisterResponse> => {
                this.ensureConnected();
                return this.fetchJSON<OfficerRegisterResponse>('/v1/barrier/officers',
                    { method: 'POST', ...wireBody(holderEnrolmentWire(req)) },
                );
            },
            registerRecoveryOfficer: async (req: OfficerRegisterRequest): Promise<OfficerRegisterResponse> => {
                this.ensureConnected();
                return this.fetchJSON<OfficerRegisterResponse>('/v1/barrier/recovery/officers',
                    { method: 'POST', ...wireBody(holderEnrolmentWire(req)) },
                );
            },
            listOfficers: async (): Promise<OfficerStatus[]> => {
                this.ensureConnected();
                return list('/v1/barrier/officers');
            },
            startRekey: async (req: RekeyStartRequest): Promise<QuorumRound> => {
                this.ensureConnected();
                return this.fetchSecretJSON<QuorumRound>('/v1/barrier/rekey/start',
                    { method: 'POST', ...jsonBody({ ...req, domain: req.domain ?? 'unseal' }) },
                    Boolean(req.soPin),
                );
            },
            revokeOfficer: async (req: OfficerRevokeRequest): Promise<QuorumRound> => {
                this.ensureConnected();
                return this.fetchSecretJSON<QuorumRound>('/v1/barrier/officers/revoke',
                    { method: 'POST', ...jsonBody({ ...req, domain: req.domain ?? 'unseal' }) },
                    Boolean(req.soPin),
                );
            },
            registerTenantOfficer: async (req: TenantOfficerRegisterRequest): Promise<OfficerRegisterResponse> => {
                this.ensureConnected();
                return this.fetchJSON<OfficerRegisterResponse>(tenantPath(req.tenantId, '/officers'),
                    { method: 'POST', ...wireBody(holderEnrolmentWire(req)) },
                );
            },
            listTenantOfficers: async (tenantId: string): Promise<OfficerStatus[]> => {
                this.ensureConnected();
                return list(tenantPath(tenantId, '/officers'));
            },
            startTenantRekey: async (req: TenantRekeyStartRequest): Promise<QuorumRound> => {
                this.ensureConnected();
                const { tenantId, ...body } = req;
                return this.fetchJSON<QuorumRound>(tenantPath(tenantId, '/rekey/start'),
                    { method: 'POST', ...jsonBody(body) },
                );
            },
            revokeTenantOfficer: async (req: TenantOfficerRevokeRequest): Promise<QuorumRound> => {
                this.ensureConnected();
                const { tenantId, ...body } = req;
                return this.fetchJSON<QuorumRound>(tenantPath(tenantId, '/officers/revoke'),
                    { method: 'POST', ...jsonBody(body) },
                );
            },
            registerDatabaseOfficer: async (req: DatabaseOfficerRegisterRequest): Promise<OfficerRegisterResponse> => {
                this.ensureConnected();
                return this.fetchJSON<OfficerRegisterResponse>(databasePath(req.database, '/officers'),
                    { method: 'POST', ...wireBody(holderEnrolmentWire(req)) },
                );
            },
            listDatabaseOfficers: async (database: string): Promise<OfficerStatus[]> => {
                this.ensureConnected();
                return list(databasePath(database, '/officers'));
            },
            initializeDatabaseShamir: async (req: DatabaseShamirInitializeRequest): Promise<DatabaseShamirInitializeResponse> => {
                this.ensureConnected();
                const { database, ...body } = req;
                return this.fetchJSON<DatabaseShamirInitializeResponse>(databasePath(database, '/shamir/initialize'),
                    { method: 'POST', ...jsonBody(body) },
                );
            },
            startDatabaseRekey: async (req: DatabaseRekeyStartRequest): Promise<QuorumRound> => {
                this.ensureConnected();
                const { database, ...body } = req;
                return this.fetchJSON<QuorumRound>(databasePath(database, '/rekey/start'),
                    { method: 'POST', ...jsonBody(body) },
                );
            },
            revokeDatabaseOfficer: async (req: DatabaseOfficerRevokeRequest): Promise<QuorumRound> => {
                this.ensureConnected();
                const { database, ...body } = req;
                return this.fetchJSON<QuorumRound>(databasePath(database, '/officers/revoke'),
                    { method: 'POST', ...jsonBody(body) },
                );
            },
            unenrolDatabaseOfficer: async (req: DatabaseOfficerUnenrolRequest): Promise<void> => {
                this.ensureConnected();
                const { database, ...body } = req;
                await this.fetchVoid(databasePath(database, '/officers/unenrol'),
                    { method: 'POST', ...jsonBody(body) },
                );
            },
        };
    }

    // -----------------------------------------------------------------------
    // Embedded server (desktop-only, not available via REST)
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get embeddedServer(): EmbeddedServerClient {
        return {
            startEmbedded: async (_config: EmbeddedConfig): Promise<void> => {
                throw new DesktopOnlyError('embeddedServer.startEmbedded');
            },
            stopEmbedded: async (): Promise<void> => {
                throw new DesktopOnlyError('embeddedServer.stopEmbedded');
            },
            isEmbedded: (): boolean => {
                return false;
            },
            hasSavedConfig: async (): Promise<boolean> => {
                return false;
            },
            restoreEmbedded: async (): Promise<void> => {
                throw new DesktopOnlyError('embeddedServer.restoreEmbedded');
            },
            savedConfig: async (): Promise<EmbeddedConfig> => {
                throw new DesktopOnlyError('embeddedServer.savedConfig');
            },
            clearSavedConfig: async (): Promise<void> => {
                throw new DesktopOnlyError('embeddedServer.clearSavedConfig');
            },
        };
    }

    // -----------------------------------------------------------------------
    // Daemon (desktop-only, not available via REST)
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get daemon(): DaemonClient {
        return {
            startDaemon: async (_configPath: string): Promise<void> => {
                throw new DesktopOnlyError('daemon.startDaemon');
            },
            stopDaemon: async (): Promise<void> => {
                throw new DesktopOnlyError('daemon.stopDaemon');
            },
            restartDaemon: async (_configPath: string): Promise<void> => {
                throw new DesktopOnlyError('daemon.restartDaemon');
            },
            daemonStatus: async (): Promise<DaemonStatus> => {
                throw new DesktopOnlyError('daemon.daemonStatus');
            },
            daemonLogs: async (_maxLines: number): Promise<string> => {
                throw new DesktopOnlyError('daemon.daemonLogs');
            },
        };
    }

    // -----------------------------------------------------------------------
    // Tenants
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get tenants(): TenantClient {
        return {
            create: async (req: CreateTenantRequest): Promise<CreateTenantResponse> => {
                this.ensureConnected();
                // The REST wire format flattens the tenant's own fields at the
                // top level and adds an "admin" key (the Go handler's
                // createTenantResponse anonymously embeds *tenantResponse);
                // split them apart to match the SDK's {tenant, admin} contract.
                // An SO PIN in the body is a secret: it goes over HTTPS with
                // redirects refused, like every other PIN-bearing call.
                const raw = await this.fetchSecretJSON<TenantInfo & {
                    admin: TenantAdminCredential;
                    so?: TenantAdminCredential;
                }>('/v1/tenants', {
                    method: 'POST',
                    ...jsonBody(req),
                }, Boolean(req.soPin));
                const { admin, so, ...tenant } = raw;
                return so === undefined ? { tenant, admin } : { tenant, admin, so };
            },
            get: async (tenantId: string): Promise<GetTenantResponse> => {
                this.ensureConnected();
                // Bare tenant on the wire; wrap to the SDK contract.
                const tenant = await this.fetchJSON<TenantInfo>(`/v1/tenants/${encodeURIComponent(tenantId)}`,
                );
                return { tenant };
            },
            list: async (): Promise<ListTenantsResponse> => {
                this.ensureConnected();
                return this.fetchJSON<ListTenantsResponse>('/v1/tenants/list');
            },
            delete: async (tenantId: string): Promise<void> => {
                this.ensureConnected();
                // DELETE /v1/tenants/{id} responds 204 No Content.
                await this.fetchVoid(`/v1/tenants/${encodeURIComponent(tenantId)}`,
                    { method: 'DELETE' },
                );
            },
            update: async (tenantId: string, req: UpdateTenantRequest): Promise<UpdateTenantResponse> => {
                this.ensureConnected();
                // Bare tenant on the wire; wrap to the SDK contract.
                const tenant = await this.fetchJSON<TenantInfo>(`/v1/tenants/${encodeURIComponent(tenantId)}`,
                    { method: 'PUT', ...jsonBody(req) },
                );
                return { tenant };
            },
            barrierInit: async (req: TenantBarrierInitRequest): Promise<TenantBarrierInitResponse> => {
                this.ensureConnected();
                // Init is two calls: init/begin asks for a nonce, and
                // init/complete must carry a signature by the first admin's key
                // over it and the connection's TLS exporter. fetch exposes
                // neither the connection nor its exporter, so when the node asks
                // for that proof this client cannot give it: the desktop app,
                // whose Go bindings sign with the connection's key, and the CLI
                // can. An unauthenticated node asks none.
                //
                // A "shamir" init is two such pairs, as the Go transports run
                // it (tenantinit.Run): the first prepares the split and answers
                // with its roster and unseal key check value, the barrier still
                // sealed; the second echoes both and keys the barrier. Only the
                // second answer reports an initialized barrier.
                const base = `/v1/tenants/${encodeURIComponent(req.tenantId)}/barrier/init`;
                // Pin the server before the first await: a connect while
                // the init is in flight must not send its later requests
                // (and the passphrase they carry) to the new server.
                const pin = { origin: this.baseUrl, generation: this.connectionGeneration };
                // passphrase is base64 on the wire; the server field is
                // `[]byte` so it can be zeroized. See seal.initialize.
                const initBody: Record<string, unknown> = { ...req };
                if (req.passphrase) initBody.passphrase = encodeBase64Utf8(req.passphrase);
                if (req.strategy !== 'shamir') {
                    // "none" and "passphrase" respond 204 No Content, which
                    // carries nothing to decode.
                    const raw = await this.tenantBarrierInitRound(pin, base, initBody);
                    return raw ?? { tenantId: req.tenantId, strategy: req.strategy ?? '' };
                }
                const first = await this.tenantBarrierInitRound(pin, base, initBody);
                if (!first?.roster || !first.unsealKeyCheck) {
                    throw new ShamirSplitMissingError(req.tenantId);
                }
                const second = await this.tenantBarrierInitRound(pin, base, {
                    ...initBody,
                    roster: first.roster,
                    unsealKeyCheck: first.unsealKeyCheck,
                });
                // The node answers the second request with the split it
                // completed; anything else is not the init this client asked for.
                if (second?.roster !== first.roster) {
                    throw new ShamirSplitMismatchError(req.tenantId, 'roster');
                }
                if (second.unsealKeyCheck !== first.unsealKeyCheck) {
                    throw new ShamirSplitMismatchError(req.tenantId, 'unseal key check');
                }
                return { ...second, holders: first.holders };
            },
            barrierUnseal: async (req: TenantBarrierUnsealRequest): Promise<void> => {
                this.ensureConnected();
                // The key is `[]byte` on the server so it can be zeroized:
                // base64 on the wire.
                await this.fetchSecretJSON<unknown>(`/v1/tenants/${encodeURIComponent(req.tenantId)}/barrier/unseal`,
                    { method: 'POST', ...jsonBody({ key: encodeBase64Utf8(req.key) }) },
                    req.key !== '',
                );
            },
            barrierStatus: async (tenantId: string): Promise<TenantBarrierStatusResponse> => {
                this.ensureConnected();
                return this.fetchJSON<TenantBarrierStatusResponse>(`/v1/tenants/${encodeURIComponent(tenantId)}/barrier/status`,
                );
            },
            barrierSeal: async (tenantId: string): Promise<void> => {
                this.ensureConnected();
                // POST /v1/tenants/{id}/barrier/seal takes no body and
                // responds 204 No Content.
                await this.fetchVoid(`/v1/tenants/${encodeURIComponent(tenantId)}/barrier/seal`,
                    { method: 'POST' },
                );
            },
            listDeleted: async (req?: ListDeletedTenantsRequest): Promise<ListDeletedTenantsResponse> => {
                this.ensureConnected();
                const page = await this.fetchJSON<ListDeletedTenantsResponse>(`/v1/tenants/deleted/list${buildQuery({
                    page_size: req?.pageSize,
                    page_token: req?.pageToken,
                })}`);
                // The server always sends the array; an empty page may be null.
                return { ...page, tombstones: page.tombstones ?? [] };
            },
            reconcileDeleted: async (): Promise<ReconcileDeletedTenantsResponse> => {
                this.ensureConnected();
                // A pass that failed for only some ids answers 200 with its
                // report, whose failed list names them.
                return this.fetchJSON<ReconcileDeletedTenantsResponse>('/v1/tenants/deleted/reconcile',
                    { method: 'POST' },
                );
            },
            updateQuotas: async (req: UpdateTenantQuotasRequest): Promise<UpdateTenantQuotasResponse> => {
                this.ensureConnected();
                // The REST handler (POST /v1/tenants/{id}/quotas) decodes a FLAT
                // quota body (top-level max_* fields), not a wrapper object, and
                // returns the bare updated tenant. Send only the quotas and wrap
                // the response to match the SDK contract.
                const tenant = await this.fetchJSON<TenantInfo>(`/v1/tenants/${encodeURIComponent(req.tenantId)}/quotas`,
                    { method: 'POST', ...jsonBody(req.quotas) },
                );
                return { tenant };
            },
            updateEntitlements: async (req: UpdateTenantEntitlementsRequest): Promise<UpdateTenantEntitlementsResponse> => {
                this.ensureConnected();
                // The REST handler (PATCH /v1/tenants/{id}/entitlements) decodes a
                // FLAT entitlements body (top-level allow_* / allowed_isolation_modes
                // fields), not a wrapper object, and returns the bare updated
                // tenant. Send only the entitlements and wrap the response to match
                // the SDK contract (mirrors updateQuotas above).
                const tenant = await this.fetchJSON<TenantInfo>(`/v1/tenants/${encodeURIComponent(req.tenantId)}/entitlements`,
                    { method: 'PATCH', ...jsonBody(req.entitlements) },
                );
                return { tenant };
            },
            addTrustAnchors: async (tenantId: string, certsPem: string): Promise<TrustAnchorList> => {
                this.ensureConnected();
                return this.fetchJSON<TrustAnchorList>(`/v1/tenants/${encodeURIComponent(tenantId)}/trust-anchors`,
                    { method: 'POST', ...jsonBody({ certsPem }) },
                );
            },
            listTrustAnchors: async (tenantId: string): Promise<TrustAnchorList> => {
                this.ensureConnected();
                return this.fetchJSON<TrustAnchorList>(`/v1/tenants/${encodeURIComponent(tenantId)}/trust-anchors`,
                );
            },
            removeTrustAnchor: async (tenantId: string, fingerprint: string): Promise<void> => {
                this.ensureConnected();
                // DELETE /v1/tenants/{id}/trust-anchors/{fingerprint} responds
                // 204 No Content.
                await this.fetchVoid(`/v1/tenants/${encodeURIComponent(tenantId)}/trust-anchors/${encodeURIComponent(fingerprint)}`,
                    { method: 'DELETE' },
                );
            },
        };
    }

    // -----------------------------------------------------------------------
    // Volume Pools
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    // ABAC policy documents travel verbatim (wireBody / fetchRawJSON): a
    // key-case conversion would rename apiVersion and the user keys of the
    // label, variable and match maps.
    get abacPolicies(): ABACPolicyClient {
        const one = (name: string, tenantId?: string): string =>
            `/v1/abac/policies/${encodeURIComponent(name)}${buildQuery({ tenant_id: tenantId })}`;
        return {
            create: async (policy: ABACPolicy): Promise<ABACPolicy> => {
                this.ensureConnected();
                return this.fetchRawJSON<ABACPolicy>('/v1/abac/policies', {
                    method: 'POST',
                    ...wireBody(policy as unknown as Record<string, unknown>),
                });
            },
            get: async (name: string, tenantId?: string): Promise<ABACPolicy> => {
                this.ensureConnected();
                return this.fetchRawJSON<ABACPolicy>(one(name, tenantId));
            },
            list: async (tenantId?: string): Promise<ABACPolicy[]> => {
                this.ensureConnected();
                const resp = await this.fetchRawJSON<{ policies: ABACPolicy[] | null }>(
                    `/v1/abac/policies${buildQuery({ tenant_id: tenantId })}`,
                );
                return resp.policies ?? [];
            },
            update: async (policy: ABACPolicy): Promise<ABACPolicy> => {
                this.ensureConnected();
                return this.fetchRawJSON<ABACPolicy>(
                    `/v1/abac/policies/${encodeURIComponent(policy.metadata.name)}`,
                    { method: 'PUT', ...wireBody(policy as unknown as Record<string, unknown>) },
                );
            },
            delete: async (name: string, tenantId?: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(one(name, tenantId), { method: 'DELETE' });
            },
        };
    }

    get volumePools(): VolumePoolClient {
        return {
            list: async (): Promise<ListVolumePoolsResponse> => {
                this.ensureConnected();
                return this.fetchJSON<ListVolumePoolsResponse>('/v1/volume-pools/list');
            },
            get: async (pool: string): Promise<VolumePoolDetail> => {
                this.ensureConnected();
                return this.fetchJSON<VolumePoolDetail>(`/v1/volume-pools/${encodeURIComponent(pool)}`);
            },
            create: async (req: CreateVolumePoolRequest): Promise<VolumePool> => {
                this.ensureConnected();
                // The wire schema is already camelCase
                // (docs/volume-pools/api.md), unlike most of this REST
                // surface's snake_case JSON tags; wireBody sends the
                // request as given, without jsonBody's camel->snake pass.
                return this.fetchJSON<VolumePool>('/v1/volume-pools', {
                    method: 'POST',
                    ...wireBody(req as unknown as Record<string, unknown>),
                });
            },
            update: async (pool: string, req: UpdateVolumePoolRequest): Promise<VolumePool> => {
                this.ensureConnected();
                return this.fetchJSON<VolumePool>(`/v1/volume-pools/${encodeURIComponent(pool)}`, {
                    method: 'PUT',
                    ...wireBody(req as unknown as Record<string, unknown>),
                });
            },
            delete: async (pool: string): Promise<void> => {
                this.ensureConnected();
                // DELETE /v1/volume-pools/{pool} responds 204 No Content.
                await this.fetchVoid(`/v1/volume-pools/${encodeURIComponent(pool)}`, { method: 'DELETE' });
            },
            listTenants: async (pool: string, req?: ListVolumePoolTenantsRequest): Promise<ListVolumePoolTenantsResponse> => {
                this.ensureConnected();
                const query = buildQuery({ page_size: req?.pageSize, page_token: req?.pageToken });
                return this.fetchJSON<ListVolumePoolTenantsResponse>(
                    `/v1/volume-pools/${encodeURIComponent(pool)}/tenants${query}`,
                );
            },
            moveTenant: async (
                tenant: string,
                toPool: string,
                options?: { allowUnencryptedDestination?: boolean },
            ): Promise<VolumePoolMove> => {
                this.ensureConnected();
                return this.fetchJSON<VolumePoolMove>(
                    `/v1/volume-pools/${encodeURIComponent(toPool)}/tenants/${encodeURIComponent(tenant)}/move`,
                    {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({
                            allowUnencryptedDestination: options?.allowUnencryptedDestination === true,
                        }),
                    },
                );
            },
            getMove: async (tenant: string): Promise<VolumePoolMove> => {
                this.ensureConnected();
                return this.fetchJSON<VolumePoolMove>(`/v1/tenants/${encodeURIComponent(tenant)}/volume-move`);
            },
            cancelMove: async (tenant: string): Promise<VolumePoolMove> => {
                this.ensureConnected();
                return this.fetchJSON<VolumePoolMove>(`/v1/tenants/${encodeURIComponent(tenant)}/volume-move`, {
                    method: 'DELETE',
                });
            },
        };
    }

    // -----------------------------------------------------------------------
    // Server Config
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get config(): ServerConfigClient {
        return {
            initialized: async (): Promise<ConfigInitializedResponse> => {
                this.ensureConnected();
                return this.fetchJSON<ConfigInitializedResponse>('/v1/config/initialized',
                );
            },
            isEmbeddedAvailable: async (): Promise<boolean> => false,
        };
    }

    // -----------------------------------------------------------------------
    // Backups
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get backups(): BackupClient {
        return {
            create: async (req: BackupRequest): Promise<BackupInfo> => {
                this.ensureConnected();
                return this.fetchJSON<BackupInfo>('/v1/backups', {
                    method: 'POST',
                    ...jsonBody(req),
                });
            },
            list: async (): Promise<ListBackupsResponse> => {
                this.ensureConnected();
                return this.fetchJSON<ListBackupsResponse>('/v1/backups/list');
            },
            get: async (id: string): Promise<BackupInfo> => {
                this.ensureConnected();
                return this.fetchJSON<BackupInfo>(`/v1/backups/${encodeURIComponent(id)}`,
                );
            },
            delete: async (id: string): Promise<void> => {
                this.ensureConnected();
                // DELETE /v1/backups/{id} responds 204 No Content.
                await this.fetchVoid(`/v1/backups/${encodeURIComponent(id)}`,
                    { method: 'DELETE' },
                );
            },
            restore: async (req: RestoreRequest): Promise<RestoreResult> => {
                this.ensureConnected();
                return this.fetchJSON<RestoreResult>('/v1/backups/restore',
                    { method: 'POST', ...jsonBody(req) },
                );
            },
            verify: async (id: string): Promise<VerifyResult> => {
                this.ensureConnected();
                return this.fetchJSON<VerifyResult>(`/v1/backups/${encodeURIComponent(id)}/verify`,
                    { method: 'POST' },
                );
            },
        };
    }

    // -----------------------------------------------------------------------
    // Rebalance
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get rebalance(): RebalanceClient {
        return {
            getShardStats: async (shardId: number): Promise<ShardStatsResponse> => {
                this.ensureConnected();
                return this.fetchJSON<ShardStatsResponse>(`/v1/rebalance/shards/${encodeURIComponent(String(shardId))}`,
                );
            },
            createPlan: async (req: RebalancePlanRequest): Promise<RebalancePlan> => {
                this.ensureConnected();
                return this.fetchJSON<RebalancePlan>('/v1/rebalance/plan', {
                    method: 'POST',
                    ...jsonBody(req),
                });
            },
            execute: async (plan: RebalancePlan): Promise<RebalanceResult> => {
                this.ensureConnected();
                return this.fetchJSON<RebalanceResult>('/v1/rebalance/execute', {
                    method: 'POST',
                    ...jsonBody(plan),
                });
            },
            getImbalanceReport: async (): Promise<ImbalanceReport> => {
                this.ensureConnected();
                return this.fetchJSON<ImbalanceReport>('/v1/rebalance/report');
            },
        };
    }

    // -----------------------------------------------------------------------
    // Credentials
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get credentials(): CredentialClient {
        return {
            submit: async (name: string, value: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchSecretVoid('/v1/credentials/submit', {
                    method: 'POST',
                    ...jsonBody({ name, value: encodeBase64Utf8(value) }),
                }, value !== '');
            },
            store: async (name: string, value: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchSecretVoid('/v1/credentials/store', {
                    method: 'POST',
                    ...jsonBody({ name, value: encodeBase64Utf8(value) }),
                }, value !== '');
            },
            retrieve: async (name: string): Promise<string> => {
                this.ensureConnected();
                interface ValueResponse { readonly value: string }
                const resp = await this.fetchJSON<ValueResponse>(`/v1/credentials/${encodeURIComponent(name)}/value`,
                );
                // The handler's value is a Go []byte, base64 on the wire
                // (RFC 4648); return the plaintext, as the Wails binding does.
                return decodeBase64Utf8(resp.value);
            },
            list: async (): Promise<string[]> => {
                this.ensureConnected();
                interface ListResponse { readonly names: string[] }
                const resp = await this.fetchJSON<ListResponse>('/v1/credentials');
                return resp.names ?? [];
            },
            strategy: async (): Promise<string> => {
                this.ensureConnected();
                interface StrategyResponse { readonly strategy: string }
                const resp = await this.fetchJSON<StrategyResponse>('/v1/credentials/strategy');
                return resp.strategy;
            },
            delete: async (name: string): Promise<void> => {
                this.ensureConnected();
                await this.fetchVoid(`/v1/credentials/${encodeURIComponent(name)}`,
                    { method: 'DELETE' },
                );
            },
            rotate: async (name: string, newValue: string, gracePeriodSeconds?: number): Promise<CredentialRotateResult> => {
                this.ensureConnected();
                return this.fetchSecretJSON<CredentialRotateResult>(`/v1/credentials/${encodeURIComponent(name)}/rotate`,
                    {
                        method: 'POST',
                        ...jsonBody({
                            name,
                            newValue: encodeBase64Utf8(newValue),
                            gracePeriodSeconds: gracePeriodSeconds ?? 0,
                        }),
                    },
                    Boolean(newValue),
                );
            },
            listVersions: async (name: string): Promise<CredentialVersionInfo[]> => {
                this.ensureConnected();
                interface VersionsResponse { readonly versions: CredentialVersionInfo[] }
                const resp = await this.fetchJSON<VersionsResponse>(`/v1/credentials/${encodeURIComponent(name)}/versions`,
                );
                return resp.versions ?? [];
            },
            retrieveVersion: async (name: string, version: number): Promise<string> => {
                this.ensureConnected();
                interface ValueResponse { readonly value: string }
                const resp = await this.fetchJSON<ValueResponse>(`/v1/credentials/${encodeURIComponent(name)}/versions/${encodeURIComponent(String(version))}`,
                );
                // The handler's value is a Go []byte, base64 on the wire
                // (RFC 4648); return the plaintext, as the Wails binding does.
                return decodeBase64Utf8(resp.value);
            },
            gcExpired: async (name: string): Promise<number> => {
                this.ensureConnected();
                interface GCResponse { readonly reaped: number }
                const resp = await this.fetchJSON<GCResponse>(`/v1/credentials/${encodeURIComponent(name)}/gc`,
                    { method: 'POST' },
                );
                return resp.reaped;
            },
        };
    }

    get dek(): DEKClient {
        return {
            status: async (tenantId?: string): Promise<TenantDEKStatus> => {
                this.ensureConnected();
                return this.fetchJSON<TenantDEKStatus>(`/v1/dek/status${buildQuery({ tenant_id: tenantId || undefined })}`);
            },
            rotate: async (tenantId?: string): Promise<TenantDEKStatus> => {
                this.ensureConnected();
                return this.fetchJSON<TenantDEKStatus>('/v1/dek/rotate', {
                    method: 'POST',
                    ...jsonBody({ tenantId: tenantId || undefined }),
                });
            },
            retire: async (version: number, tenantId?: string): Promise<TenantDEKStatus> => {
                this.ensureConnected();
                return this.fetchJSON<TenantDEKStatus>('/v1/dek/retire', {
                    method: 'POST',
                    ...jsonBody({ tenantId: tenantId || undefined, version }),
                });
            },
            rewrap: async (req: TenantDEKRewrapRequest): Promise<TenantDEKRewrapResult> => {
                this.ensureConnected();
                return this.fetchJSON<TenantDEKRewrapResult>('/v1/dek/rewrap', {
                    method: 'POST',
                    ...jsonBody({
                        tenantId: req.tenantId || undefined,
                        ciphertext: req.ciphertext,
                        aad: req.aad || undefined,
                    }),
                });
            },
        };
    }

    // -----------------------------------------------------------------------
    // Audit
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get audit(): AuditQueryClient {
        return {
            query: async (f: AuditFilter = {}): Promise<AuditPage> => {
                this.ensureConnected();
                return this.fetchJSON<AuditPage>(`/v1/audit/events${auditEventsQuery(f)}`);
            },
            verifyChain: async (): Promise<AuditVerifyResult> => {
                this.ensureConnected();
                return this.fetchJSON<AuditVerifyResult>('/v1/audit/verify');
            },
            verifyReplicatedChain: async (tenantId?: string): Promise<ChainContinuityResult> => {
                this.ensureConnected();
                const query =
                    tenantId !== undefined && tenantId !== ''
                        ? `?tenant_id=${encodeURIComponent(tenantId)}`
                        : '';
                // The server writes audit.ChainContinuityReport, a Go struct
                // without JSON tags: the wire keys are its field names.
                const wire = await this.fetchJSON<{
                    Verified?: boolean;
                    Reason?: string;
                    Records?: number;
                    Head?: number;
                    Low?: number;
                    Genesis?: boolean;
                }>(`/v1/audit/replicated/verify${query}`);
                return {
                    verified: wire.Verified === true,
                    ...(wire.Reason ? { reason: wire.Reason } : {}),
                    records: wire.Records ?? 0,
                    head: wire.Head ?? 0,
                    low: wire.Low ?? 0,
                    genesis: wire.Genesis === true,
                };
            },
        };
    }

    get vlog(): VlogClient {
        const post = async <T>(path: string, body: unknown): Promise<T> => {
            this.ensureConnected();
            return this.fetchJSON<T>(path, { method: 'POST', ...jsonBody(body) });
        };
        const get = async <T>(path: string, params: Record<string, string | number | undefined>): Promise<T> => {
            this.ensureConnected();
            return this.fetchJSON<T>(`${path}${buildQuery(params)}`);
        };
        return {
            create: (req: VlogCreateRequest) => post<VlogCreateResult>('/vlog/log', req),
            list: () => get<VlogListResult>('/vlog/logs', {}),
            append: (req: VlogAppendRequest) => post<VlogAppendResult>('/vlog/append', req),
            get: (req: VlogGetRequest) =>
                get<VlogGetResult>('/vlog/entries', { log: req.log, from: req.from, limit: req.limit }),
            proveInclusion: (req: VlogInclusionRequest) =>
                get<VlogInclusionProof>('/vlog/proof/inclusion', { log: req.log, index: req.index, size: req.size }),
            proveConsistency: (req: VlogConsistencyRequest) =>
                get<VlogConsistencyProof>('/vlog/proof/consistency', {
                    log: req.log,
                    size1: req.size1,
                    size2: req.size2,
                }),
            head: (log: string) => get<VlogHead>('/vlog/head', { log }),
            signHead: (log: string) => post<VlogSignHeadResult>('/vlog/head/sign', { log }),
            rotateKey: (req: VlogRotateKeyRequest) => post<VlogRotateKeyResult>('/vlog/key/rotate', req),
            expireBodies: (req: VlogExpireRequest) => post<VlogExpireResult>('/vlog/expire', req),
        };
    }

    // ── Embedding (node-wide, no database scope) ────────────────

    get embedding(): EmbeddingClient {
        const post = async <T>(path: string, body: unknown): Promise<T> => {
            this.ensureConnected();
            return this.fetchJSON<T>(path, { method: 'POST', ...jsonBody(body) });
        };
        return {
            embed: (req: EmbedRequest) => post<EmbedResponse>('/v1/embeddings', req),
            batchEmbed: (req: BatchEmbedRequest) => post<BatchEmbedResponse>('/v1/embeddings/batch', req),
            listModels: async (provider?: string) => {
                this.ensureConnected();
                return this.fetchJSON<ListEmbeddingModelsResponse>(
                    `/v1/embedding/models${buildQuery({ provider })}`,
                );
            },
        };
    }

    // -----------------------------------------------------------------------
    // Connection Manager
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get connectionManager(): ConnectionManagerClient {
        return {
            listProfiles: async (): Promise<ConnectionProfile[]> => {
                throw new DesktopOnlyError('connectionManager.listProfiles');
            },
            saveProfile: async (_profile: ConnectionProfile): Promise<void> => {
                throw new DesktopOnlyError('connectionManager.saveProfile');
            },
            deleteProfile: async (_id: string): Promise<void> => {
                throw new DesktopOnlyError('connectionManager.deleteProfile');
            },
            connect: async (_profileId: string): Promise<ConnectionState> => {
                throw new DesktopOnlyError('connectionManager.connect');
            },
            disconnect: async (_profileId: string): Promise<void> => {
                throw new DesktopOnlyError('connectionManager.disconnect');
            },
            getState: async (_profileId: string): Promise<ConnectionState | null> => {
                throw new DesktopOnlyError('connectionManager.getState');
            },
            setActive: async (_profileId: string): Promise<void> => {
                throw new DesktopOnlyError('connectionManager.setActive');
            },
            getActiveProfileId: async (): Promise<string> => {
                throw new DesktopOnlyError('connectionManager.getActiveProfileId');
            },
            isEmbeddedAvailable: async (): Promise<boolean> => false,
        };
    }

    // -----------------------------------------------------------------------
    // Internal
    // -----------------------------------------------------------------------

    /**
     * Throws {@link NotConnectedError} if the client has not been connected
     * via {@link ConnectionClient.connect}.
     */
    private ensureConnected(): void {
        if (!this.connected) {
            throw new NotConnectedError();
        }
    }

    /**
     * Refuses `operation` unless the server's capability report lists the
     * cluster feature `system-node-record`. A server without it drops
     * `system_node` from the request and answers success.
     */
    private async requireSystemNodeRecord(operation: string): Promise<void> {
        const report = await this.fetchJSON<{ activeFeatures?: readonly string[] }>('/capabilities');
        if (!report.activeFeatures?.includes('system-node-record')) {
            throw new UnsupportedOptionError(operation, 'systemNode',
                'the server does not report the cluster feature system-node-record');
        }
    }

    // -----------------------------------------------------------------------
    // Request helpers (database-scope aware)
    //
    // Every service getter routes its requests through these three wrappers
    // rather than the module-level request functions. The wrappers inject the
    // X-QRDB-Database header for DATA-PLANE paths only when this client is
    // database-scoped; management/admin/system paths never carry the header.
    // This keeps the database scope in exactly one place instead of at ~150
    // individual call sites.
    // -----------------------------------------------------------------------

    /**
     * Returns the database scope header for a data-plane path, or `undefined`
     * when this client is unscoped or the path is a management/admin endpoint.
     */
    private scopeHeaders(path: string): Record<string, string> | undefined {
        if (this.activeDatabase !== '' && isDataPlanePath(path)) {
            return { [HEADER_DATABASE]: this.activeDatabase };
        }
        return undefined;
    }

    /** Merges the database scope header into a request init, when applicable. */
    private scopedInit(path: string, init?: RequestInit): RequestInit | undefined {
        const dbHeaders = this.scopeHeaders(path);
        if (dbHeaders === undefined) {
            return init;
        }
        return {
            ...init,
            headers: {
                ...(init?.headers as Record<string, string> | undefined),
                ...dbHeaders,
            },
        };
    }

    /** Database-scope-aware wrapper over {@link requestJSON}. */
    private fetchJSON<T>(path: string, init?: RequestInit): Promise<T> {
        return requestJSON<T>(this.baseUrl, path, this.scopedInit(path, init));
    }

    /** fetchJSON without response key conversion (user-keyed maps). */
    private fetchRawJSON<T>(path: string, init?: RequestInit): Promise<T> {
        return requestJSON<T>(this.baseUrl, path, this.scopedInit(path, init), false);
    }

    /**
     * Like fetchJSON, but returns the server's JSON keys as sent. The
     * collection group's contract (CollectionInfo, ListDocumentsResponse,
     * DocumentResponse) is the Go handlers' snake_case shape, which the
     * Wails transport returns unchanged; a user document's own keys must
     * never be renamed either.
     */
    private fetchWireJSON<T>(path: string, init?: RequestInit): Promise<T> {
        return requestJSON<T>(this.baseUrl, path, this.scopedInit(path, init), false);
    }

    /**
     * Issues one init/begin, init/complete pair of a tenant barrier init under
     * base, returning the decoded answer, or undefined for 204 No Content.
     * Both requests go through the secret guard when body carries a
     * passphrase, so an http:// base URL is refused before init/begin.
     */
    private async tenantBarrierInitRound(
        pin: { origin: string; generation: number },
        base: string,
        body: Record<string, unknown>,
    ): Promise<TenantBarrierInitResponse | undefined> {
        const secret = Boolean(body.passphrase);
        // Every send goes to the origin the call started on, and none goes
        // out once the client has been reconnected: a passphrase or a split
        // meant for one server must never reach another.
        const beginPath = `${base}/begin`;
        this.assertConnectionPinned(pin, 'tenants.barrierInit');
        const challenge = await requestSecret(requestJSON<{ nonce?: string }>, pin.origin, beginPath,
            this.scopedInit(beginPath, { method: 'POST' }), secret);
        if (challenge?.nonce) {
            throw new DesktopOnlyError('tenants.barrierInit with proof of possession');
        }
        this.assertConnectionPinned(pin, 'tenants.barrierInit');
        // "none" and "passphrase" answer 204 No Content, which fetchJSON
        // cannot parse.
        return requestSecret(requestOptionalJSON<TenantBarrierInitResponse>, pin.origin, `${base}/complete`,
            { method: 'POST', ...jsonBody(body) }, secret);
    }

    /**
     * Throws ConnectionChangedError when the client was reconnected since
     * pin was taken.
     */
    private assertConnectionPinned(pin: { origin: string; generation: number }, operation: string): void {
        if (this.connectionGeneration !== pin.generation) {
            throw new ConnectionChangedError(operation, pin.origin);
        }
    }

    /** Database-scope-aware wrapper over {@link requestVoid}. */
    private fetchVoid(path: string, init?: RequestInit): Promise<void> {
        return requestVoid(this.baseUrl, path, this.scopedInit(path, init));
    }

    /**
     * fetchSecretJSON is fetchJSON for a body carrying a secret; see
     * requestSecret. secret false, for a request whose optional secret is
     * absent, makes it fetchJSON.
     */
    private fetchSecretJSON<T>(path: string, init?: RequestInit, secret = true): Promise<T> {
        return requestSecret(requestJSON<T>, this.baseUrl, path, this.scopedInit(path, init), secret);
    }

    /** fetchSecretVoid is fetchVoid for a body carrying a secret; see fetchSecretJSON. */
    private fetchSecretVoid(path: string, init?: RequestInit, secret = true): Promise<void> {
        return requestSecret(requestVoid, this.baseUrl, path, this.scopedInit(path, init), secret);
    }

    /** Database-scope-aware wrapper over {@link requestText}. */
    private fetchText(path: string, init?: RequestInit): Promise<string> {
        return requestText(this.baseUrl, path, this.scopedInit(path, init));
    }
}

// ---------------------------------------------------------------------------
// Conversion helpers
// ---------------------------------------------------------------------------

/** Maps numeric SortOrder values to their REST API query parameter strings. */
const SORT_ORDER_STRINGS: Record<number, string> = {
    0: 'none',
    1: 'ascend',
    2: 'descend',
};

/** Maps numeric SortTarget values to their REST API query parameter strings. */
const SORT_TARGET_STRINGS: Record<number, string> = {
    0: 'key',
    1: 'version',
    2: 'create_revision',
    3: 'mod_revision',
    4: 'value',
};

/** Maps numeric AggFunc values to their REST API query parameter strings. */
const AGG_FUNC_STRINGS: Record<number, string> = {
    0: 'none',
    1: 'avg',
    2: 'sum',
    3: 'min',
    4: 'max',
    5: 'count',
    6: 'percentile',
    7: 'first',
    8: 'last',
};

/** Converts a numeric SortOrder to its REST API string, or undefined. */
function sortOrderToString(order: number | undefined): string | undefined {
    if (order === undefined || order === 0) {
        return undefined;
    }
    return SORT_ORDER_STRINGS[order];
}

/** Converts a numeric SortTarget to its REST API string, or undefined. */
function sortTargetToString(target: number | undefined): string | undefined {
    if (target === undefined || target === 0) {
        return undefined;
    }
    return SORT_TARGET_STRINGS[target];
}

/** Converts a numeric AggFunc to its REST API string. */
function aggFuncToString(fn: number): string {
    return AGG_FUNC_STRINGS[fn] ?? 'avg';
}

/** Maps a wire aggregation name back to its AggFunc number (0, none, when unknown). */
function aggFuncFromString(name: string | undefined): AggFunc | undefined {
    if (!name) {
        return undefined;
    }
    const entry = Object.entries(AGG_FUNC_STRINGS).find(([, v]) => v === name);
    return (entry ? Number(entry[0]) : 0) as AggFunc;
}

/** A time-series point as the REST transport encodes it. */
interface RawTSPoint {
    metric: string;
    value: number;
    /** Nanoseconds since the epoch. */
    timestamp: number;
    tags?: Record<string, string>;
}

function rawTSPointToPoint(p: RawTSPoint): TSDataPoint {
    return {
        metric: p.metric,
        timestampNs: p.timestamp,
        value: p.value,
        tags: tagsMapToArray(p.tags),
    };
}

function tagsMapToArray(tags: Record<string, string> | undefined): { key: string; value: string }[] {
    return tags ? Object.entries(tags).map(([key, value]) => ({ key, value })) : [];
}

/** Converts a TSTag array to a Record<string, string> map for the REST API. */
function tagsArrayToMap(
    tags: readonly { readonly key: string; readonly value: string }[] | undefined,
): Record<string, string> | undefined {
    if (!tags || tags.length === 0) {
        return undefined;
    }
    const result: Record<string, string> = {};
    for (const tag of tags) {
        result[tag.key] = tag.value;
    }
    return result;
}

// ---------------------------------------------------------------------------
// Transaction wire-format serializers
// ---------------------------------------------------------------------------

/**
 * Normalizes watch event types from the REST SSE stream. The server emits
 * `type: "PUT"` / `type: "DELETE"` as strings, but the SDK's EventType is
 * numeric (0 = put, 1 = delete). Mutates the response in place so downstream
 * consumers see a consistent numeric type matching the declared EventType.
 */
function normalizeWatchEventTypes(resp: WatchResponse): void {
    if (!resp.events) return;
    for (const evt of resp.events) {
        const t = evt.type as unknown;
        if (typeof t === 'string') {
            (evt as { type: number }).type = t === 'DELETE' ? 1 : 0;
        }
    }
}

/**
 * Maps numeric CompareTarget enum values to the string names the REST API
 * expects. Server: handlers_transaction.go compareTargetMap.
 */
const COMPARE_TARGET_STRINGS: Record<number, string> = {
    0: 'version',
    1: 'create_revision',
    2: 'mod_revision',
    3: 'value',
};

/**
 * Maps numeric CompareResult enum values to the string names the REST API
 * expects. Server: handlers_transaction.go compareResultMap.
 */
const COMPARE_RESULT_STRINGS: Record<number, string> = {
    0: 'equal',
    1: 'greater',
    2: 'less',
    3: 'not_equal',
};

/**
 * Maps numeric OpType enum values to the string names the REST API expects.
 * Server: handlers_transaction.go restOpTypeMap.
 */
const OP_TYPE_STRINGS: Record<number, string> = {
    0: 'put',
    1: 'get',
    2: 'delete',
    3: 'range',
};

/** Wire representation of a compare precondition sent to POST /tx. */
interface WireCompare {
    key: string;
    target: string;
    result: string;
    value?: string;
    version?: number;
    create_revision?: number;
    mod_revision?: number;
}

/** Wire representation of a transaction/batch operation sent to POST /tx or POST /batch. */
interface WireOp {
    type: string;
    key: string;
    value?: string;
    range_end?: string;
    lease_id?: number;
}

/** Converts a {@link Compare} to its REST wire format. */
function serializeCompare(c: import('./types.js').Compare): WireCompare {
    const wire: WireCompare = {
        key: c.key,
        target: COMPARE_TARGET_STRINGS[c.target] ?? 'version',
        result: COMPARE_RESULT_STRINGS[c.result] ?? 'equal',
    };
    if (c.value !== undefined) {
        wire.value = c.value;
    }
    if (c.version !== undefined) {
        wire.version = c.version;
    }
    if (c.createRevision !== undefined) {
        wire.create_revision = c.createRevision;
    }
    if (c.modRevision !== undefined) {
        wire.mod_revision = c.modRevision;
    }
    return wire;
}

/** Converts an {@link Op} to its REST wire format. */
function serializeOp(op: import('./types.js').Op): WireOp {
    const wire: WireOp = {
        type: OP_TYPE_STRINGS[op.type] ?? 'put',
        key: op.key,
    };
    if (op.value !== undefined) {
        wire.value = op.value;
    }
    if (op.rangeEnd !== undefined) {
        wire.range_end = op.rangeEnd;
    }
    if (op.leaseId !== undefined) {
        wire.lease_id = op.leaseId;
    }
    return wire;
}
