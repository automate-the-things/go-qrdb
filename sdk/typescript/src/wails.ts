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
    GroupClient,
    UserAuthFactorClient,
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
    CollectionInfo,
    CreateCollectionRequest,
    CreateDatabaseRequest,
    CreateNamespaceRequest,
    DaemonStatus,
    DocumentResponse,
    DatabaseBarrierConfig,
    DatabaseBarrierStatus,
    DatabaseConnectionConfig,
    DatabaseRaftConfig,
    DatabaseProtocolConfig,
    DatabaseEtcdProtocolInfo,
    DatabaseSQLConfig,
    DatabaseCompactionConfig,
    UpdateDatabaseCompactionRequest,
    UpdateDatabaseProtocolRequest,
    UpdateDatabaseSQLRequest,
    MintJoinTokenResponse,
    PendingJoinRequest,
    MetricFamily,
    CreateNamespaceResponse,
    CreateRoleRequest,
    CreateGroupRequest,
    Group,
    GroupMember,
    AddUserAuthFactorRequest,
    AddUserAuthFactorResult,
    RotateUserAuthFactorRequest,
    UserAuthFactor,
    UserAuthFactorList,
    ListGroupsRequest,
    ListGroupsResponse,
    UpdateGroupRequest,
    CreateUserRequest,
    DatabaseInfo,
    InsertDocumentRequest,
    InsertDocumentResponse,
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
    LeaseInfo,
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
    ListVolumePoolTenantsResponse,
    ListVolumePoolTenantsRequest,
    CreateVolumePoolRequest,
    UpdateVolumePoolRequest,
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
import type { AuditFilter, AuditPage, AuditVerifyResult, ChainContinuityResult } from './audit.js';
import { NotImplementedError } from './errors.js';
import { parsePrometheusText } from './metrics.js';
import {
    createGroupWire,
    groupFromWire,
    groupMemberFromWire,
    groupPageFromWire,
    listGroupsWire,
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
    rotateUserAuthFactorWire,
    userAuthFactorFromWire,
    userAuthFactorListFromWire,
    type AddUserAuthFactorWireResult,
    type UserAuthFactorListWire,
    type UserAuthFactorWire,
} from './user-factor-wire.js';

import {
    ceremonyOfficerWire,
    decodeMVCCKV,
    decodeOpResponses,
    decodeRestoreResult,
    deepSnakeToCamel,
    deepCamelToSnake,
    decodeBase64Utf8,
    distanceMetricToIpcWire,
    encodeBase64Utf8,
    holderEnrolmentWire,
    normalizeDatabaseBarrierStatus,
    normalizeOfficerStatus,
    indexTypeToIpcWire,
    normalizeVectorEnumFields,
    normalizeVectorIDField,
    searchResponseFromWire,
    vectorIDToWire,
} from './transform.js';
import type { WireSearchResponse } from './transform.js';

// ---------------------------------------------------------------------------
// SDK version constant
// ---------------------------------------------------------------------------

/** Current SDK version string. */
const SDK_VERSION = '0.1.0';

// ---------------------------------------------------------------------------
// camelCase → snake_case conversion for Wails IPC boundary
// ---------------------------------------------------------------------------

/**
 * Recursively converts all object keys from camelCase to snake_case before
 * passing arguments to Go Wails bindings. Go transport structs use snake_case
 * JSON tags so the Wails IPC serializer must receive snake_case keys.
 *
 * Delegates to the shared {@link deepCamelToSnake} transformer.
 */
function toSnake<T>(obj: T): T {
    return deepCamelToSnake(obj) as T;
}

/**
 * Recursively converts all object keys from snake_case to camelCase on the
 * response returned by a Wails binding call. Go's encoding/json respects the
 * struct's json tags (e.g. `json:"is_leader"`) so responses arrive as
 * snake_case and must be transformed before SDK consumers see them.
 *
 * Delegates to the shared {@link deepSnakeToCamel} transformer.
 */
function fromSnake<T>(obj: unknown): T {
    return deepSnakeToCamel(obj) as T;
}

/**
 * Wraps a Wails binding namespace so that every method call automatically
 * applies {@link fromSnake} to the resolved value. Methods returning void
 * (undefined) are passed through without transformation.
 *
 * This avoids having to call `fromSnake` at every call site while keeping the
 * transformation logic in a single place.
 */
function wrapBindings(
    b: Record<string, (...args: unknown[]) => Promise<unknown>>,
): Record<string, (...args: unknown[]) => Promise<unknown>> {
    return new Proxy(b, {
        get(target, prop: string) {
            const fn = target[prop];
            if (typeof fn !== 'function') return fn;
            return (...args: unknown[]) =>
                fn.apply(target, args).then(
                    (result: unknown) =>
                        result === undefined || result === null
                            ? result
                            : fromSnake(result),
                    (err: unknown) => {
                        throw toError(err);
                    },
                );
        },
    });
}

/**
 * Normalizes the rejections of a binding to Errors, like wrapBindings, but
 * hands results back unchanged. For bindings that speak snake_case Go JSON
 * mapped by a wire module (AuthFactorBinding): fromSnake would also rename
 * free-form keys such as a factor's metadata. Also for documents whose keys
 * are the wire format itself (ABACPolicyBinding: policies carry apiVersion
 * and user-keyed label, variable and match maps), and for answers keyed by
 * the user's own names (KVBinding, SQLBinding).
 */
function wrapErrors(
    b: Record<string, (...args: unknown[]) => Promise<unknown>>,
): Record<string, (...args: unknown[]) => Promise<unknown>> {
    return new Proxy(b, {
        get(target, prop: string) {
            const fn = target[prop];
            if (typeof fn !== 'function') return fn;
            return (...args: unknown[]) =>
                fn.apply(target, args).catch((err: unknown) => {
                    throw toError(err);
                });
        },
    });
}

/**
 * Prepends the database scope to every call of a binding whose Go methods
 * take the target database as their first argument (VectorBinding): the
 * Go side resolves the connection's client through Client.DatabaseScoped,
 * so the operation reaches that database and not the connection's default
 * one. An empty name is the unscoped client.
 */
function withDatabaseArg(
    b: Record<string, (...args: unknown[]) => Promise<unknown>>,
    database: string,
): Record<string, (...args: unknown[]) => Promise<unknown>> {
    return new Proxy(b, {
        get(target, prop: string) {
            const fn = target[prop];
            if (typeof fn !== 'function') return fn;
            return (...args: unknown[]) => fn(database, ...args);
        },
    });
}

/**
 * Normalizes a binding rejection to an Error. The Wails runtime rejects a
 * Go method's error as its message string, not an Error, so callers that
 * test `instanceof Error` would otherwise lose the server's message.
 */
export function toError(err: unknown): Error {
    if (err instanceof Error) return err;
    if (typeof err === 'string') return new Error(err);
    if (typeof err === 'object' && err !== null && typeof (err as { message?: unknown }).message === 'string') {
        return new Error((err as { message: string }).message);
    }
    return new Error(String(err));
}

// ---------------------------------------------------------------------------
// Wails binding accessor
// ---------------------------------------------------------------------------

/**
 * The Wails build toolchain generates TypeScript bindings under `window.go`.
 * Each Go binding struct becomes available as `window.go.main.<StructName>`.
 * Since these bindings are generated at build time, we access them via a
 * typed helper that returns the binding namespace from the global window.
 */
interface WailsBindings {
    main: {
        KVBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        AdminBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        MVCCBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        TransactionBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        BatchBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        WatchBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        LeaseBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        IndexBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        TimeSeriesBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        VectorBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        RAGBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        UserBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        InvitationBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        RoleBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        ABACPolicyBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        GroupBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        AuthFactorBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        CertBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        CollectionBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        DatabaseBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        SQLBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        SealBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        EmbeddedServerBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        DaemonBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        ConfigBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        TenantBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        BackupBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        OfficerBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        CeremonyBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        RebalanceBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        LockBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        CredentialBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        AuditBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        VolumePoolBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        VlogBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
            EmbeddingBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        ConnectionManagerBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
    };
}

/** Returns the Wails-generated binding namespace from the global window object. */
function getBindings(): WailsBindings {
    return (window as unknown as { go: WailsBindings }).go;
}

/** Returns true when the Wails runtime IPC bindings are available on window. */
function hasBindings(): boolean {
    return typeof (window as unknown as Record<string, unknown>).go !== 'undefined';
}

/**
 * Minimal type declaration for the Wails v2 runtime event bus
 * available at `window.runtime` inside a Wails application.
 */
interface WailsRuntime {
    EventsOnMultiple(
        eventName: string,
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        callback: (...data: any[]) => void,
        maxCallbacks: number,
    ): () => void;
    EventsOff(eventName: string, ...additionalEventNames: string[]): void;
}

// ---------------------------------------------------------------------------
// WailsClient
// ---------------------------------------------------------------------------

/**
 * Wails transport implementation of the QRDB {@link Client} interface.
 * Wraps the auto-generated Wails TypeScript bindings that communicate with
 * the Go backend via IPC.
 *
 * This client is only usable inside a Wails desktop application where the
 * `window.go.main.*Binding` namespaces are available.
 */
export class WailsClient implements Client {

    /**
     * Tracks whether the embedded server is currently running. Shared with
     * every database-scoped client derived from this one: there is one
     * embedded server per process.
     */
    private readonly embedded: { running: boolean };

    /**
     * The database this client targets; empty for the unscoped client
     * (the connection's default, the `system` database). Named apart from
     * the `database` getter, which returns the DatabaseClient.
     */
    private readonly activeDatabase: string;

    constructor(database = '', embedded?: { running: boolean }) {
        this.activeDatabase = database;
        this.embedded = embedded ?? { running: false };
    }

    /**
     * @inheritdoc
     *
     * The scoped client shares this client's bindings and passes the
     * database name to every binding that reads or writes the KV keyspace
     * (KV, MVCC, lease, transaction, batch, watch and lock), which scope the
     * Go SDK client with DatabaseScoped. `system` and the empty string name the connection's
     * default database, as on the REST client.
     */
    databaseScoped(name: string): Client {
        const target = name === 'system' ? '' : name;
        if (target === this.activeDatabase) return this;
        return new WailsClient(target, this.embedded);
    }

    // -----------------------------------------------------------------------
    // Connection
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get connection(): ConnectionClient {
        return {
            connect: async (_address: string): Promise<void> => {
                // Wails IPC is always connected when the app is running.
                // The address parameter is ignored because IPC does not use
                // network addressing.
            },
            disconnect: async (): Promise<void> => {
                // No-op: IPC lifecycle is managed by the Wails runtime.
            },
            isConnected: (): boolean => {
                return hasBindings();
            },
            getVersion: (): Record<string, string> => {
                return {
                    sdk: SDK_VERSION,
                    server: 'embedded',
                };
            },
        };
    }

    // -----------------------------------------------------------------------
    // KV
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get kv(): KVClient {
        // Not wrapBindings: a scan is keyed by the user's keys.
        const b = wrapErrors(getBindings().main.KVBinding);
        // Every KV binding takes the scoped database first, as MVCC does, so
        // browsing, saves and lookups reach the same database; "" is the
        // connection's default database.
        const database = this.activeDatabase;
        return {
            put: async (key: string, value: string, options?: KVPutOptions): Promise<void> => {
                if (options?.writeMode !== undefined) {
                    await b.PutWithMode(database, key, value, options.writeMode);
                    return;
                }
                await b.Put(database, key, value);
            },
            get: async (key: string, options?: KVGetOptions): Promise<string> => {
                if (options?.consistency !== undefined) {
                    return b.GetWithConsistency(database, key, options.consistency) as Promise<string>;
                }
                return b.Get(database, key) as Promise<string>;
            },
            putIfAbsent: async (key: string, value: string): Promise<boolean> => {
                return b.PutIfAbsent(database, key, value) as Promise<boolean>;
            },
            compareAndSwap: async (key: string, expected: string, next: string): Promise<boolean> => {
                return b.CompareAndSwap(database, key, expected, next) as Promise<boolean>;
            },
            delete: async (key: string): Promise<void> => {
                await b.Delete(database, key);
            },
            list: async (prefix: string): Promise<string[]> => {
                return b.List(database, prefix) as Promise<string[]>;
            },
            exists: async (key: string): Promise<boolean> => {
                return b.Exists(database, key) as Promise<boolean>;
            },
            scan: async (prefix: string): Promise<Record<string, string>> => {
                return b.Scan(database, prefix) as Promise<Record<string, string>>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Admin
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get admin(): AdminClient {
        const b = wrapBindings(getBindings().main.AdminBinding);
        return {
            health: async (): Promise<HealthResponse> => {
                return b.Health() as Promise<HealthResponse>;
            },
            status: async (): Promise<StatusResponse> => {
                return b.Status() as Promise<StatusResponse>;
            },
            peers: async (): Promise<PeersResponse> => {
                return b.Peers() as Promise<PeersResponse>;
            },
            getTopology: async (): Promise<TopologyResponse> => {
                return b.GetTopology() as Promise<TopologyResponse>;
            },
            nodeCompaction: async (): Promise<DatabaseCompactionConfig | undefined> => {
                // AdminBinding.NodeCompaction returns the Go
                // *DatabaseCompactionConfig: null when no policy is set.
                const policy = (await b.NodeCompaction()) as DatabaseCompactionConfig | null;
                return policy ?? undefined;
            },
            setNodeCompaction: async (compaction?: DatabaseCompactionConfig): Promise<DatabaseCompactionConfig | undefined> => {
                // AdminBinding.SetNodeCompaction takes a
                // *DatabaseCompactionConfig: null turns the policy off.
                const policy = (await b.SetNodeCompaction(compaction ?? null)) as DatabaseCompactionConfig | null;
                return policy ?? undefined;
            },
            mintJoinToken: async (
                nodeId: string,
                ttlSeconds?: number,
                systemNode?: boolean,
            ): Promise<MintJoinTokenResponse> => {
                if (systemNode) {
                    // AdminBinding.MintJoinToken takes no such value; a
                    // token without it would not be what was asked for.
                    throw new NotImplementedError('admin.mintJoinToken with systemNode');
                }
                // AdminBinding.MintJoinToken forwards to the active
                // connection only when it is an authenticated external
                // (remote) one; the Go binding refuses the embedded server,
                // whose transport carries no authorization of its own
                // (docs/embedding.md, "Trust model").
                return fromSnake<MintJoinTokenResponse>(await b.MintJoinToken(nodeId, ttlSeconds ?? 0));
            },
            joinTokenMintable: async (): Promise<boolean> => {
                return (await b.JoinTokenMintable()) === true;
            },
            // The desktop binding has no join-request review: a desktop
            // operator reviews joins through a remote (REST) connection.
            listJoinRequests: async (): Promise<PendingJoinRequest[]> => {
                throw new NotImplementedError('admin.listJoinRequests');
            },
            approveJoinRequest: async (): Promise<void> => {
                throw new NotImplementedError('admin.approveJoinRequest');
            },
            rejectJoinRequest: async (): Promise<void> => {
                throw new NotImplementedError('admin.rejectJoinRequest');
            },
            setSystemNode: async (): Promise<void> => {
                throw new NotImplementedError('admin.setSystemNode');
            },
            retireJoinIdentity: async (): Promise<void> => {
                throw new NotImplementedError('admin.retireJoinIdentity');
            },
            addMember: async (
                shardId: number,
                replicaId: number,
                raftAddr: string,
            ): Promise<void> => {
                await b.AddMember(shardId, replicaId, raftAddr);
            },
            removeMember: async (shardId: number, replicaId: number): Promise<void> => {
                await b.RemoveMember(shardId, replicaId);
            },
            requestSnapshot: async (shardId: number): Promise<void> => {
                await b.RequestSnapshot(shardId);
            },
            drain: async (): Promise<void> => {
                await b.Drain();
            },
            promoteMember: async (shardId: number, replicaId: number): Promise<void> => {
                await b.PromoteMember(shardId, replicaId);
            },
            addObserver: async (
                shardId: number,
                replicaId: number,
                raftAddr: string,
                identity?: string,
            ): Promise<void> => {
                await b.AddObserver(shardId, replicaId, raftAddr, identity ?? '');
            },
            transferLeadership: async (shardId: number, replicaId: number): Promise<void> => {
                await b.TransferLeadership(shardId, replicaId);
            },
            startShard: async (req: StartShardRequest): Promise<void> => {
                // StartShardRequest's json tags are snake_case (shard_id,
                // replica_id, members, join); members keys are replica IDs.
                await b.StartShard(toSnake(req));
            },
            stopShard: async (shardId: number): Promise<void> => {
                await b.StopShard(shardId);
            },
            stateHashes: async (shardIds?: readonly number[]): Promise<StateHashesResponse> => {
                return fromSnake<StateHashesResponse>(await b.StateHashes(shardIds ?? []));
            },
            capabilities: async (): Promise<CapabilitiesResponse> => {
                return b.Capabilities() as Promise<CapabilitiesResponse>;
            },
            metrics: async (): Promise<MetricFamily[]> => {
                // AdminBinding.Metrics answers the Prometheus text exposition
                // (the embedded server's registries, or a remote profile's
                // GET /metrics); the same parser as RestClient reads it.
                return parsePrometheusText(await b.Metrics() as string);
            },
        };
    }

    // -----------------------------------------------------------------------
    // MVCC
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get mvcc(): MVCCClient {
        const b = wrapBindings(getBindings().main.MVCCBinding);
        // Every MVCC binding takes the scoped database first; "" is the
        // connection's default database.
        const database = this.activeDatabase;
        return {
            putWithLease: async (
                key: string,
                value: string,
                leaseId: number,
            ): Promise<MVCCKeyValue> => {
                // MVCCBinding returns *transport.MVCCKeyValue unconverted, so
                // the Wails IPC JSON marshaling base64-encodes its []byte
                // key/value fields, same as the REST wire. Decode to
                // plaintext for consistency with kv.get/kv.scan (see
                // decodeMVCCKV in transform.ts for the full explanation).
                const kv = await b.PutWithLease(database, key, value, leaseId) as MVCCKeyValue;
                return decodeMVCCKV(kv);
            },
            getRevision: async (key: string): Promise<MVCCKeyValue> => {
                const kv = await b.GetRevision(database, key) as MVCCKeyValue;
                return decodeMVCCKV(kv);
            },
            getAtRevision: async (key: string, revision: number): Promise<MVCCKeyValue> => {
                const kv = await b.GetAtRevision(database, key, revision) as MVCCKeyValue;
                return decodeMVCCKV(kv);
            },
            range: async (
                start: string,
                end: string,
                opts: RangeOptions,
            ): Promise<RangeResponse> => {
                const resp = await b.Range(database, start, end, toSnake(opts)) as RangeResponse;
                return { ...resp, kvs: (resp.kvs ?? []).map(decodeMVCCKV) };
            },
            compact: async (revision: number): Promise<void> => {
                await b.Compact(database, revision);
            },
            currentRevision: async (): Promise<number> => {
                return b.CurrentRevision(database) as Promise<number>;
            },
            restoreToRevision: async (
                req: RestoreRevisionRequest,
            ): Promise<RestoreRevisionResult> => {
                // prefix/keys are plaintext in the public API; base64-encode
                // them here to match the server's binary-safe []byte field
                // convention over Wails IPC, the same wire contract
                // MVCCKeyValue's key/value fields use. MVCCBinding.RestoreToRevision
                // is expected to take a single snake_case request object
                // (mirroring TransactionBinding.Execute) and return
                // *transport.RestoreRevisionResult unconverted.
                const wireReq: Record<string, unknown> = { revision: req.revision };
                if (req.prefix !== undefined) {
                    wireReq.prefix = encodeBase64Utf8(req.prefix);
                }
                if (req.keys !== undefined) {
                    wireReq.keys = req.keys.map(encodeBase64Utf8);
                }
                if (req.dryRun !== undefined) {
                    wireReq.dryRun = req.dryRun;
                }
                if (req.force !== undefined) {
                    wireReq.force = req.force;
                }
                const result = await b.RestoreToRevision(database, toSnake(wireReq)) as RestoreRevisionResult;
                // Response change/conflict "key" fields carry the same
                // base64 []byte encoding as MVCCKeyValue; decode to
                // plaintext for consistency.
                return decodeRestoreResult(result);
            },
        };
    }

    // -----------------------------------------------------------------------
    // Transaction
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get transaction(): TransactionClient {
        const b = wrapBindings(getBindings().main.TransactionBinding);
        const database = this.activeDatabase;
        return {
            execute: async (req: TransactionRequest): Promise<TransactionResponse> => {
                // TransactionBinding.Execute returns
                // *transport.TransactionResponse unconverted, so Get/Range
                // op results carry base64-encoded MVCCKeyValue key/value
                // over Wails IPC, same as the REST wire. Decode to
                // plaintext for consistency.
                const resp = await b.Execute(database, toSnake(req)) as TransactionResponse;
                return { ...resp, responses: decodeOpResponses(resp.responses) };
            },
        };
    }

    // -----------------------------------------------------------------------
    // Batch
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get batch(): BatchClient {
        const b = wrapBindings(getBindings().main.BatchBinding);
        const database = this.activeDatabase;
        return {
            execute: async (ops: readonly Op[]): Promise<BatchResponse> => {
                // BatchBinding.Execute returns *transport.BatchResponse
                // unconverted, so Get/Range op results carry base64-encoded
                // MVCCKeyValue key/value over Wails IPC, same as the REST
                // wire. Decode to plaintext for consistency.
                const resp = await b.Execute(database, toSnake(ops)) as BatchResponse;
                return { ...resp, responses: decodeOpResponses(resp.responses) };
            },
            importFile: async (filePath: string, opts: ImportOptions): Promise<ImportResult> => {
                return b.ImportFile(database, filePath, toSnake(opts)) as Promise<ImportResult>;
            },
            importContent: async (_data: Uint8Array | Blob, _opts: ImportContentOptions): Promise<ImportResult> => {
                // The desktop app reads the file natively; importFile takes its path.
                throw new NotImplementedError('batch.importContent');
            },
            availableCodecs: async (): Promise<readonly string[]> => {
                return b.AvailableCodecs() as Promise<readonly string[]>;
            },
            availableImportFormats: async (): Promise<readonly string[]> => {
                return b.AvailableImportFormats() as Promise<readonly string[]>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Watch
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get watch(): WatchClient {
        const b = wrapBindings(getBindings().main.WatchBinding);
        return {
            watch: async (key: string, opts: WatchOptions): Promise<WatchHandle> => {
                return this.createWailsWatchHandle(b, key, opts, false);
            },
            watchPrefix: async (prefix: string, opts: WatchOptions): Promise<WatchHandle> => {
                return this.createWailsWatchHandle(b, prefix, opts, true);
            },
        };
    }

    /**
     * Creates a {@link WatchHandle} backed by the Wails IPC watch binding.
     * Events are delivered through the Wails runtime event bus and dispatched
     * to registered callbacks.
     */
    private async createWailsWatchHandle(
        b: Record<string, (...args: unknown[]) => Promise<unknown>>,
        keyOrPrefix: string,
        opts: WatchOptions,
        isPrefix: boolean,
    ): Promise<WatchHandle> {
        const eventCallbacks: Array<(events: readonly WatchEvent[]) => void> = [];
        const cancelCallbacks: Array<(response: WatchResponse) => void> = [];

        // Invoke the Go binding to start the watch. It returns a watch ID.
        const watchId = isPrefix
            ? await b.WatchPrefix(this.activeDatabase, keyOrPrefix, toSnake(opts)) as number
            : await b.Watch(this.activeDatabase, keyOrPrefix, toSnake(opts)) as number;

        // Subscribe to the Wails runtime event bus for this watch ID.
        // Go emits events via wailsruntime.EventsEmit(ctx, eventName, data)
        // which delivers data as direct arguments to callbacks registered
        // with window.runtime.EventsOnMultiple.
        const eventName = `qrdb:watch:${String(watchId)}`;
        const rt = (window as unknown as { runtime: WailsRuntime }).runtime;
        const unsubscribe = rt.EventsOnMultiple(eventName, (resp: WatchResponse) => {
            if (resp.canceled) {
                for (const cb of cancelCallbacks) {
                    cb(resp);
                }
            } else if (resp.events && resp.events.length > 0) {
                for (const cb of eventCallbacks) {
                    cb(resp.events);
                }
            }
        }, -1);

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
                unsubscribe();
                await b.CancelWatch(watchId);
            },
        };
    }

    // -----------------------------------------------------------------------
    // Lease
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get lease(): LeaseClient {
        const b = wrapBindings(getBindings().main.LeaseBinding);
        // Leases live in the scoped database, so a lease granted here binds
        // the keys mvcc.putWithLease writes there; "" is the default.
        const database = this.activeDatabase;
        return {
            grant: async (ttl: number): Promise<LeaseInfo> => {
                return b.Grant(database, ttl) as Promise<LeaseInfo>;
            },
            revoke: async (leaseId: number): Promise<void> => {
                await b.Revoke(database, leaseId);
            },
            keepAlive: async (leaseId: number): Promise<LeaseInfo> => {
                return b.KeepAlive(database, leaseId) as Promise<LeaseInfo>;
            },
            timeToLive: async (leaseId: number): Promise<LeaseInfo> => {
                return b.TimeToLive(database, leaseId) as Promise<LeaseInfo>;
            },
            list: async (): Promise<readonly LeaseInfo[]> => {
                return b.List(database) as Promise<readonly LeaseInfo[]>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Lock
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get lock(): LockClient {
        const b = wrapBindings(getBindings().main.LockBinding);
        const database = this.activeDatabase;
        return {
            acquire: async (req: LockAcquireRequest): Promise<LockInfo> => {
                return b.Acquire(database, toSnake(req)) as Promise<LockInfo>;
            },
            tryLock: async (req: LockAcquireRequest): Promise<LockInfo> => {
                return b.TryLock(database, toSnake(req)) as Promise<LockInfo>;
            },
            release: async (req: LockReleaseRequest): Promise<void> => {
                await b.Release(database, toSnake(req));
            },
            extend: async (req: LockExtendRequest): Promise<LockInfo> => {
                return b.Extend(database, toSnake(req)) as Promise<LockInfo>;
            },
            status: async (key: string): Promise<LockInfo | null> => {
                const result = await b.Status(database, key);
                return result as LockInfo | null;
            },
            list: async (prefix?: string): Promise<LockListResponse> => {
                return b.List(database, prefix ?? '') as Promise<LockListResponse>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Index
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get index(): IndexClient {
        const b = wrapBindings(getBindings().main.IndexBinding);
        // Every index binding takes the scoped database first, as KV does, so
        // an index created in a database workspace indexes (and constrains)
        // that workspace's KV writes; "" is the connection's default database.
        const database = this.activeDatabase;
        return {
            create: async (req: IndexCreateRequest): Promise<void> => {
                await b.Create(database, toSnake(req));
            },
            drop: async (name: string): Promise<void> => {
                await b.Drop(database, name);
            },
            query: async (indexName: string, value: string): Promise<IndexQueryResponse> => {
                return b.Query(database, indexName, value) as Promise<IndexQueryResponse>;
            },
            scan: async (
                indexName: string,
                start: string,
                end: string,
            ): Promise<IndexScanResponse> => {
                return b.Scan(database, indexName, start, end) as Promise<IndexScanResponse>;
            },
            list: async (): Promise<IndexListResponse> => {
                return b.List(database) as Promise<IndexListResponse>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // TimeSeries
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get timeSeries(): TimeSeriesClient | null {
        // Every TimeSeriesBinding method takes the database first, as the
        // KV and vector bindings do, so a databaseScoped client's reads and
        // writes reach its own database rather than the default one.
        const b = withDatabaseArg(wrapBindings(getBindings().main.TimeSeriesBinding), this.activeDatabase);
        return {
            write: async (point: TSDataPoint): Promise<void> => {
                await b.Write(toSnake(point));
            },
            writeBatch: async (points: readonly TSDataPoint[]): Promise<void> => {
                await b.WriteBatch(toSnake(points));
            },
            query: async (req: TSQueryRequest): Promise<TSQueryResponse> => {
                return b.Query(toSnake(req)) as Promise<TSQueryResponse>;
            },
            aggregate: async (req: TSAggregateRequest): Promise<TSAggregateResponse> => {
                return b.Aggregate(toSnake(req)) as Promise<TSAggregateResponse>;
            },
            writePoint: async (point: TSDataPoint): Promise<void> => {
                await b.WritePoint(toSnake(point));
            },
            richQuery: async (req: TSRichQueryRequest): Promise<TSRichQueryResponse> => {
                return b.RichQuery(toSnake(req)) as Promise<TSRichQueryResponse>;
            },
            deleteSeries: async (req: TSDeleteRequest): Promise<TSDeleteResponse> => {
                return b.DeleteSeries(toSnake(req)) as Promise<TSDeleteResponse>;
            },
            getRetention: async (req: TSGetRetentionRequest): Promise<TSGetRetentionResponse> => {
                return b.GetRetention(toSnake(req)) as Promise<TSGetRetentionResponse>;
            },
            setRetention: async (req: TSSetRetentionRequest): Promise<void> => {
                await b.SetRetention(toSnake(req));
            },
            listMetrics: async (req: TSListMetricsRequest): Promise<TSListMetricsResponse> => {
                return b.ListMetrics(toSnake(req)) as Promise<TSListMetricsResponse>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Vector
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get vector(): VectorClient | null {
        const b = withDatabaseArg(wrapBindings(getBindings().main.VectorBinding), this.activeDatabase);
        return {
            createNamespace: async (
                req: CreateNamespaceRequest,
            ): Promise<CreateNamespaceResponse> => {
                // The Go SDK transport (sdk/go/transport/vector_types.go)
                // expects distance_metric / index_type as its canonical
                // lowercase strings, not the SDK's numeric proto enums, and
                // the index parameters under index_config.
                return b.CreateNamespace(toSnake({
                    namespace: req.namespace,
                    dimension: req.dimension,
                    distanceMetric: distanceMetricToIpcWire(req.distanceMetric),
                    indexType: indexTypeToIpcWire(req.indexType),
                    indexConfig: req.indexParams,
                    shardId: req.shardId,
                })) as Promise<CreateNamespaceResponse>;
            },
            deleteNamespace: async (req: DeleteNamespaceRequest): Promise<void> => {
                await b.DeleteNamespace(toSnake(req));
            },
            listNamespaces: async (
                req: ListNamespacesRequest,
            ): Promise<ListNamespacesResponse> => {
                const resp = await b.ListNamespaces(toSnake(req)) as ListNamespacesResponse;
                // Namespace entries that arrive as info objects carry wire
                // enum strings; convert them to the SDK's numeric enums.
                return {
                    ...resp,
                    namespaces: (resp.namespaces ?? []).map(normalizeVectorEnumFields),
                };
            },
            getNamespaceInfo: async (req: GetNamespaceInfoRequest): Promise<NamespaceInfo> => {
                const info = await b.GetNamespaceInfo(toSnake(req)) as NamespaceInfo;
                return normalizeVectorEnumFields(info);
            },
            upsertVector: async (req: UpsertVectorRequest): Promise<UpsertVectorResponse> => {
                // The Go SDK transport carries vector IDs as uint64 values;
                // the SDK's string IDs are converted at the IPC boundary.
                return b.UpsertVector(toSnake({ ...req, id: vectorIDToWire(req.id) })) as Promise<UpsertVectorResponse>;
            },
            getVector: async (req: GetVectorRequest): Promise<VectorData> => {
                // The Go request defaults both include flags to false, which
                // omits the values and the metadata; a vector read is whole.
                const vec = await b.GetVector({
                    ...toSnake({ ...req, id: vectorIDToWire(req.id) }),
                    include_vector: true,
                    include_metadata: true,
                }) as VectorData;
                return normalizeVectorIDField(vec);
            },
            deleteVector: async (req: DeleteVectorRequest): Promise<void> => {
                await b.DeleteVector(toSnake({ ...req, id: vectorIDToWire(req.id) }));
            },
            batchUpsert: async (req: BatchUpsertRequest): Promise<BatchUpsertResponse> => {
                // The binding answers the Go BatchUpsertResponse
                // {ids, versions, timestamp, success, inserted_count}: the
                // upserted count is inserted_count, the rest failed.
                const resp = await b.BatchUpsert(toSnake({
                    ...req,
                    vectors: req.vectors.map((v) => ({ ...v, id: vectorIDToWire(v.id) })),
                })) as { insertedCount?: number } | null;
                const succeeded = resp?.insertedCount ?? 0;
                return { succeeded, failed: Math.max(0, req.vectors.length - succeeded) };
            },
            batchDeleteVectors: async (
                req: BatchDeleteVectorsRequest,
            ): Promise<BatchDeleteVectorsResponse> => {
                // The binding answers the Go BatchDeleteVectorsResponse
                // {deleted_count, failed_ids, timestamp, success}.
                const resp = await b.BatchDeleteVectors(toSnake({
                    ...req,
                    ids: req.ids.map(vectorIDToWire),
                })) as { deletedCount?: number; failedIds?: readonly (number | string)[] | null } | null;
                const failedIds = resp?.failedIds ?? [];
                return {
                    deleted: resp?.deletedCount ?? 0,
                    failed: failedIds.length,
                    errors: failedIds.map((id) => ({ id: String(id), error: 'not deleted' })),
                };
            },
            listVectors: async (req: ListVectorsRequest): Promise<ListVectorsResponse> => {
                const resp = await b.ListVectors(toSnake(req)) as ListVectorsResponse;
                return {
                    ...resp,
                    vectors: (resp.vectors ?? []).map(normalizeVectorIDField),
                };
            },
            updateMetadata: async (req: UpdateMetadataRequest): Promise<void> => {
                await b.UpdateMetadata(toSnake({ ...req, id: vectorIDToWire(req.id) }));
            },
            searchSimilar: async (
                req: SearchSimilarRequest,
            ): Promise<SearchSimilarResponse> => {
                const resp = await b.SearchSimilar(toSnake(req)) as SearchSimilarResponse;
                return { ...resp, results: (resp.results ?? []).map(normalizeVectorIDField) };
            },
            searchByMetadata: async (
                req: SearchByMetadataRequest,
            ): Promise<SearchByMetadataResponse> => {
                const resp = await b.SearchByMetadata(toSnake(req)) as SearchByMetadataResponse;
                return { ...resp, results: (resp.results ?? []).map(normalizeVectorIDField) };
            },
            hybridSearch: async (
                req: HybridSearchRequest,
            ): Promise<HybridSearchResponse> => {
                // The binding takes transport.HybridSearchRequest, which reads
                // query_vector and metadata_filter, and answers query_duration.
                const resp = await b.HybridSearch(toSnake({
                    namespace: req.namespace,
                    queryVector: req.vector,
                    k: req.k,
                    metadataFilter: req.metadataFilters,
                    includeVectors: true,
                    includeMetadata: true,
                    consistency: req.consistency,
                    shardId: req.shardId,
                })) as WireSearchResponse | null;
                return searchResponseFromWire(resp ?? {});
            },
            searchByID: async (req: SearchByIDRequest): Promise<SearchSimilarResponse> => {
                const resp = await b.SearchByID(toSnake({
                    ...req,
                    id: vectorIDToWire(req.id),
                })) as SearchSimilarResponse;
                return { ...resp, results: (resp.results ?? []).map(normalizeVectorIDField) };
            },
            rebuildIndex: async (
                req: RebuildIndexRequest,
            ): Promise<RebuildIndexResponse> => {
                return b.RebuildIndex(toSnake(req)) as Promise<RebuildIndexResponse>;
            },
            getRebuildProgress: async (
                req: GetRebuildProgressRequest,
            ): Promise<RebuildProgress> => {
                return b.GetRebuildProgress(toSnake(req)) as Promise<RebuildProgress>;
            },
            getIndexStats: async (req: GetIndexStatsRequest): Promise<IndexStats> => {
                const stats = await b.GetIndexStats(toSnake(req)) as IndexStats;
                return normalizeVectorEnumFields(stats);
            },
            compactNamespace: async (
                req: CompactNamespaceRequest,
            ): Promise<CompactNamespaceResponse> => {
                return b.CompactNamespace(toSnake(req)) as Promise<CompactNamespaceResponse>;
            },
            getCompactionProgress: async (
                req: GetCompactionProgressRequest,
            ): Promise<CompactionProgress> => {
                return b.GetCompactionProgress(toSnake(req)) as Promise<CompactionProgress>;
            },
        };
    }

    /** @inheritdoc */
    get rag(): RAGClient | null {
        // RAGBinding's Go methods take the database first, as VectorBinding's
        // do, and the request in the Go SDK's snake_case transport types.
        const b = withDatabaseArg(wrapBindings(getBindings().main.RAGBinding), this.activeDatabase);
        return {
            ingestDocument: async (req: RAGIngestRequest): Promise<RAGIngestResponse> => {
                return b.IngestDocument(toSnake(req)) as Promise<RAGIngestResponse>;
            },
            query: async (req: RAGQueryRequest): Promise<RAGQueryResponse> => {
                const resp = await b.Query(toSnake(req)) as { results?: RAGQueryResponse['results'] | null } | null;
                return { results: resp?.results ?? [] };
            },
            listDocuments: async (req: RAGListDocumentsRequest): Promise<RAGListDocumentsResponse> => {
                const resp = await b.ListDocuments(toSnake(req)) as {
                    documents?: RAGListDocumentsResponse['documents'] | null;
                    total?: number;
                } | null;
                return { documents: resp?.documents ?? [], total: resp?.total ?? 0 };
            },
            deleteDocument: async (req: RAGDeleteDocumentRequest): Promise<RAGDeleteDocumentResponse> => {
                return b.DeleteDocument(toSnake(req)) as Promise<RAGDeleteDocumentResponse>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Users
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get users(): UserClient {
        const b = wrapBindings(getBindings().main.UserBinding);
        return {
            create: async (req: CreateUserRequest): Promise<User> => {
                return b.Create(toSnake(req)) as Promise<User>;
            },
            get: async (id: string): Promise<User> => {
                return b.Get(id) as Promise<User>;
            },
            update: async (req: UpdateUserRequest): Promise<User> => {
                return b.Update(toSnake(req)) as Promise<User>;
            },
            delete: async (id: string): Promise<void> => {
                await b.Delete(id);
            },
            list: async (req: ListUsersRequest): Promise<ListUsersResponse> => {
                return b.List(toSnake(req)) as Promise<ListUsersResponse>;
            },
            enable: async (id: string): Promise<void> => {
                await b.Enable(id);
            },
            disable: async (id: string): Promise<void> => {
                await b.Disable(id);
            },
            activatePending: async (id: string): Promise<User> => {
                return b.ActivatePending(id) as Promise<User>;
            },
            suspend: async (id: string): Promise<void> => {
                await b.Suspend(id);
            },
            unsuspend: async (id: string): Promise<void> => {
                await b.Unsuspend(id);
            },
            getUserByUsername: async (username: string, tenantId?: string): Promise<User> => {
                return b.GetByUsername(tenantId ?? '', username) as Promise<User>;
            },
            getUserByEmail: async (email: string, tenantId?: string): Promise<User> => {
                return b.GetByEmail(tenantId ?? '', email) as Promise<User>;
            },
            getUserByCertThumbprint: async (thumbprint: string): Promise<User> => {
                return b.GetByCertThumbprint(thumbprint) as Promise<User>;
            },
            addCertBinding: async (
                userId: string,
                thumbprint: string,
                notAfterUnix?: number,
            ): Promise<User> => {
                return b.AddCertBinding(userId, thumbprint, notAfterUnix ?? 0) as Promise<User>;
            },
            removeCertBinding: async (
                userId: string,
                thumbprint: string,
            ): Promise<User> => {
                return b.RemoveCertBinding(userId, thumbprint) as Promise<User>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Invitations
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get invitations(): InvitationClient {
        const b = wrapBindings(getBindings().main.InvitationBinding);
        return {
            invite: async (req: InviteUserRequest): Promise<Invitation> => {
                // roleIDs/keyPinFingerprint are literal camelCase on the
                // wire (cmd/qrdb/bindings_invitations.go delegates straight
                // to transport.InviteUserRequest); see certs.issueCert
                // above -- toSnake() would mangle them.
                return b.Invite(req) as Promise<Invitation>;
            },
            redeem: async (
                req: RedeemInvitationRequest,
                options?: RedeemInvitationOptions,
            ): Promise<EnrolledCert> => {
                // UNAUTHENTICATED by design, and with no existing connection
                // to reuse: options names where to dial, exactly as the
                // CLI's --server/--transport/--ca-file do (see
                // cmd/qrdb/bindings_invitations.go's RedeemInput).
                return b.Redeem({
                    server: options?.server ?? '',
                    transport: options?.transport ?? '',
                    caFile: options?.caFile ?? '',
                    tenantID: req.tenantID,
                    token: req.token,
                    csrPEM: req.csrPEM,
                    certPEM: req.certPEM,
                    chainPEM: req.chainPEM,
                }) as Promise<EnrolledCert>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Roles
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get roles(): RoleClient {
        const b = wrapBindings(getBindings().main.RoleBinding);
        return {
            create: async (req: CreateRoleRequest): Promise<Role> => {
                return b.Create(toSnake(req)) as Promise<Role>;
            },
            get: async (id: string): Promise<Role> => {
                return b.Get(id) as Promise<Role>;
            },
            update: async (req: UpdateRoleRequest): Promise<Role> => {
                return b.Update(toSnake(req)) as Promise<Role>;
            },
            delete: async (id: string): Promise<void> => {
                await b.Delete(id);
            },
            list: async (req: ListRolesRequest): Promise<ListRolesResponse> => {
                return b.List(toSnake(req)) as Promise<ListRolesResponse>;
            },
            assign: async (userId: string, roleId: string): Promise<void> => {
                await b.Assign(userId, roleId);
            },
            unassign: async (userId: string, roleId: string): Promise<void> => {
                await b.Unassign(userId, roleId);
            },
            authorize: async (req: AuthorizeRequest): Promise<AuthorizeDecision> => {
                return b.Authorize(req) as Promise<AuthorizeDecision>;
            },
            listPermissions: async (): Promise<ListPermissionsResponse> => {
                return b.ListPermissions() as Promise<ListPermissionsResponse>;
            },
            reconcileBuiltIn: async (tenantId?: string): Promise<ReconcileRolesResponse> => {
                const wire = await b.Reconcile(toSnake(tenantId ? { tenantId } : {}));
                return reconcileRolesFromWire(wire as ReconcileRolesWire);
            },
            reconcileBuiltInAllTenants: async (): Promise<ReconcileAllTenantsRolesResponse> => {
                const wire = await b.ReconcileAllTenants();
                return reconcileAllTenantsRolesFromWire(wire as ReconcileAllTenantsRolesWire);
            },
            listOwnPermissions: async (): Promise<PermissionInfo[]> => {
                const perms = (await b.ListOwnPermissions()) as PermissionInfo[] | null;
                return perms ?? [];
            },
        };
    }

    /**
     * @inheritdoc
     *
     * GroupBinding takes the Go transport group types, whose JSON keys are
     * camelCase with Go-style ID suffixes (tenantID, roleIDs): requests are
     * built in that wire form and sent verbatim (never snake-cased), and
     * responses are mapped exactly as the REST client maps them.
     */
    get groups(): GroupClient {
        const b = wrapBindings(getBindings().main.GroupBinding);
        return {
            create: async (req: CreateGroupRequest): Promise<Group> => {
                return groupFromWire(await b.Create(createGroupWire(req)) as GroupWire);
            },
            get: async (id: string): Promise<Group> => {
                return groupFromWire(await b.Get(id) as GroupWire);
            },
            getByName: async (name: string, tenantId?: string): Promise<Group> => {
                const wire: Record<string, unknown> = { name };
                if (tenantId !== undefined) wire['tenantID'] = tenantId;
                return groupFromWire(await b.GetByName(wire) as GroupWire);
            },
            update: async (req: UpdateGroupRequest): Promise<Group> => {
                const wire = { ...updateGroupWire(req), id: req.id };
                return groupFromWire(await b.Update(wire) as GroupWire);
            },
            delete: async (id: string): Promise<void> => {
                await b.Delete(id);
            },
            list: async (req?: ListGroupsRequest): Promise<ListGroupsResponse> => {
                return groupPageFromWire(await b.List(listGroupsWire(req)) as ListGroupsWire);
            },
            addMember: async (groupId: string, userId: string): Promise<void> => {
                await b.AddMember(userId, groupId);
            },
            removeMember: async (groupId: string, userId: string): Promise<void> => {
                await b.RemoveMember(userId, groupId);
            },
            members: async (groupId: string): Promise<readonly GroupMember[]> => {
                const resp = await b.Members(groupId) as { members?: readonly GroupMemberWire[] | null };
                return (resp?.members ?? []).map(groupMemberFromWire);
            },
        };
    }

    // A user's authentication factors through the desktop AuthFactorBinding,
    // which speaks the Go transport auth-factor JSON with user_id tagged
    // `,string` so a Snowflake above 2^53 keeps every digit. Get, Rotate and
    // Relabel resolve to the record itself.
    /** @inheritdoc */
    get authFactors(): UserAuthFactorClient {
        const b = wrapErrors(getBindings().main.AuthFactorBinding);
        return {
            add: async (req: AddUserAuthFactorRequest): Promise<AddUserAuthFactorResult> => {
                return addUserAuthFactorResultFromWire(await b.Add(addUserAuthFactorWire(req)) as AddUserAuthFactorWireResult);
            },
            list: async (userId: string): Promise<UserAuthFactorList> => {
                return userAuthFactorListFromWire(await b.List(userId) as UserAuthFactorListWire);
            },
            get: async (factorId: string): Promise<UserAuthFactor> => {
                return userAuthFactorFromWire(await b.Get(factorId) as UserAuthFactorWire);
            },
            remove: async (factorId: string, opts?: { readonly force?: boolean }): Promise<void> => {
                await b.Remove(factorId, opts?.force === true);
            },
            rotate: async (req: RotateUserAuthFactorRequest): Promise<UserAuthFactor> => {
                return userAuthFactorFromWire(await b.Rotate(rotateUserAuthFactorWire(req)) as UserAuthFactorWire);
            },
            relabel: async (factorId: string, label: string): Promise<UserAuthFactor> => {
                return userAuthFactorFromWire(await b.Relabel(factorId, label) as UserAuthFactorWire);
            },
        };
    }

    // -----------------------------------------------------------------------
    // Certs
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get certs(): CertClient {
        const b = wrapBindings(getBindings().main.CertBinding);
        return {
            issueCert: async (req: IssueCertRequest): Promise<EnrolledCert> => {
                // IssueCertInput's wire tags (csrPEM, ttl) are literal
                // camelCase, not the SDK's usual snake_case Wails IPC
                // convention (cmd/qrdb/bindings_certs.go); send verbatim —
                // toSnake() would mangle "csrPEM" into "csr_p_e_m".
                return b.Issue({ username: req.username, csrPEM: req.csrPEM, ttl: req.ttl }) as Promise<EnrolledCert>;
            },
            enrollCert: async (req: EnrollCertRequest): Promise<EnrolledCert> => {
                // Same literal-camelCase wire contract as issueCert above.
                return b.Enroll({ username: req.username, certPEM: req.certPEM, chainPEM: req.chainPEM }) as Promise<EnrolledCert>;
            },
            issueCertWithLocalKey: async (username: string, ttl?: string): Promise<IssuedCertWithKey> => {
                // Omitting csrPEM tells the desktop binding to generate a key
                // pair LOCALLY and return it alongside the issued
                // certificate; the server only ever sees the resulting CSR.
                return b.Issue({ username, ttl }) as Promise<IssuedCertWithKey>;
            },
            export: async (req: ExportCertRequest): Promise<ExportCertResponse> => {
                // certPEM/keyPEM are also literal camelCase on the wire; see
                // issueCert above. toSnake() previously mangled them into
                // "cert_p_e_m"/"key_p_e_m", silently breaking every export.
                return b.Export(req) as Promise<ExportCertResponse>;
            },
            revoke: async (serial: string): Promise<void> => {
                await b.Revoke(serial);
            },
            list: async (tenantId: string): Promise<ListCertsResponse> => {
                return b.List(tenantId) as Promise<ListCertsResponse>;
            },
            putDelegationPolicy: async (req: DelegationPolicyRequest): Promise<DelegationPolicy> => {
                // transport.DelegationPolicyRequest's tags are literal
                // (principal, scope, ttl); send verbatim, not toSnake().
                return b.PutDelegationPolicy({ principal: req.principal, scope: req.scope, ttl: req.ttl ?? '' }) as Promise<DelegationPolicy>;
            },
            listDelegationPolicies: async (): Promise<DelegationPolicy[]> => {
                // A rejected binding promise propagates: a refusal is never [].
                const out = (await b.ListDelegationPolicies()) as DelegationPolicy[] | null;
                return out ?? [];
            },
            deleteDelegationPolicy: async (principal: string): Promise<void> => {
                await b.DeleteDelegationPolicy(principal);
            },
        };
    }

    // -----------------------------------------------------------------------
    // Database
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get database(): DatabaseClient {
        const b = wrapBindings(getBindings().main.DatabaseBinding);
        return {
            create: async (req: CreateDatabaseRequest): Promise<DatabaseInfo> => {
                return b.Create(req) as Promise<DatabaseInfo>;
            },
            get: async (name: string): Promise<DatabaseInfo> => {
                return b.Get(name) as Promise<DatabaseInfo>;
            },
            list: async (): Promise<DatabaseInfo[]> => {
                return b.List() as Promise<DatabaseInfo[]>;
            },
            drop: async (name: string): Promise<void> => {
                await b.Drop(name);
            },
            updateProtocol: async (name: string, protocol: DatabaseProtocolConfig): Promise<DatabaseInfo> => {
                // DatabaseBinding.UpdateProtocol takes the Go
                // UpdateDatabaseProtocolRequest, whose JSON is {mysql, postgresql}.
                const req: UpdateDatabaseProtocolRequest = {
                    mysql: protocol.mysql ?? false,
                    postgresql: protocol.postgresql ?? false,
                };
                return b.UpdateProtocol(name, req) as Promise<DatabaseInfo>;
            },
            updateEtcd: async (name: string, etcd: DatabaseEtcdProtocolInfo): Promise<DatabaseInfo> => {
                // DatabaseBinding.UpdateEtcd takes the Go
                // UpdateDatabaseEtcdRequest: {enabled, listenAddr, advertiseClientUrls}.
                return b.UpdateEtcd(name, {
                    enabled: etcd.enabled,
                    listenAddr: etcd.listenAddr,
                    ...(etcd.advertiseClientUrls === undefined || etcd.advertiseClientUrls.length === 0
                        ? {}
                        : { advertiseClientUrls: etcd.advertiseClientUrls }),
                }) as Promise<DatabaseInfo>;
            },
            seal: async (name: string): Promise<void> => {
                await b.Seal(name);
            },
            unseal: async (name: string, secret: string): Promise<void> => {
                await b.Unseal(name, secret);
            },
            updateSQL: async (name: string, sql?: DatabaseSQLConfig): Promise<DatabaseInfo> => {
                // DatabaseBinding.UpdateSQL takes the Go UpdateDatabaseSQLRequest,
                // whose JSON is {sql: {...}}; an absent sql restores the defaults.
                const req: UpdateDatabaseSQLRequest = sql === undefined ? {} : { sql };
                return b.UpdateSQL(name, req) as Promise<DatabaseInfo>;
            },
            updateCompaction: async (name: string, compaction?: DatabaseCompactionConfig): Promise<DatabaseInfo> => {
                // DatabaseBinding.UpdateCompaction takes the Go
                // UpdateDatabaseCompactionRequest, whose JSON is {compaction: {...}};
                // an absent compaction turns the policy off.
                const req: UpdateDatabaseCompactionRequest = compaction === undefined ? {} : { compaction };
                return b.UpdateCompaction(name, req) as Promise<DatabaseInfo>;
            },
            updateRaft: async (name: string, raft: DatabaseRaftConfig): Promise<DatabaseInfo> => {
                return b.UpdateRaft(name, { raft }) as Promise<DatabaseInfo>;
            },
            updateBarrier: async (name: string, barrier: DatabaseBarrierConfig): Promise<DatabaseInfo> => {
                return b.UpdateBarrier(name, { barrier }) as Promise<DatabaseInfo>;
            },
            barrierStatus: async (name: string): Promise<DatabaseBarrierStatus> => {
                return normalizeDatabaseBarrierStatus(await b.BarrierStatus(name) as DatabaseBarrierStatus);
            },
            updateConnection: async (name: string, connection: DatabaseConnectionConfig): Promise<DatabaseInfo> => {
                return b.UpdateConnection(name, { connection }) as Promise<DatabaseInfo>;
            },
            scale: async (name: string, targetReplicas: number): Promise<DatabaseInfo> => {
                return b.Scale(name, targetReplicas) as Promise<DatabaseInfo>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Collection
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get collection(): CollectionClient {
        const b = wrapBindings(getBindings().main.CollectionBinding);
        return {
            create: async (req: CreateCollectionRequest): Promise<CollectionInfo> => {
                return b.Create(toSnake(req)) as Promise<CollectionInfo>;
            },
            get: async (database: string, name: string): Promise<CollectionInfo> => {
                return b.Get(database, name) as Promise<CollectionInfo>;
            },
            list: async (database: string): Promise<CollectionInfo[]> => {
                const resp = await b.List(database) as { collections?: CollectionInfo[] } | null;
                return resp?.collections ?? [];
            },
            drop: async (database: string, name: string): Promise<void> => {
                await b.Drop(database, name);
            },
            insertDocument: async (req: InsertDocumentRequest): Promise<InsertDocumentResponse> => {
                return b.InsertDocument(toSnake(req)) as Promise<InsertDocumentResponse>;
            },
            getDocument: async (
                database: string,
                collection: string,
                id: string,
            ): Promise<DocumentResponse> => {
                return b.GetDocument(database, collection, id) as Promise<DocumentResponse>;
            },
            updateDocument: async (req: UpdateDocumentRequest): Promise<void> => {
                await b.UpdateDocument(toSnake(req));
            },
            deleteDocument: async (
                database: string,
                collection: string,
                id: string,
            ): Promise<void> => {
                await b.DeleteDocument(database, collection, id);
            },
            listDocuments: async (req: ListDocumentsRequest): Promise<ListDocumentsResponse> => {
                return b.ListDocuments(toSnake(req)) as Promise<ListDocumentsResponse>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // SQL
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get sql(): SQLClient {
        // Not wrapBindings: a row is keyed by the user's column names, and the
        // envelope (columns, rows, rowCount, duration) has no snake_case field.
        const b = wrapErrors(getBindings().main.SQLBinding);
        return {
            query: async (query: string, database: string): Promise<SQLQueryResult> => {
                return b.Execute(query, database) as Promise<SQLQueryResult>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Seal
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get seal(): SealClient {
        const b = wrapBindings(getBindings().main.SealBinding);
        return {
            initialize: async (secret: string): Promise<void> => {
                await b.Initialize(secret);
            },
            initializeShamir: async (req: ShamirInitializeRequest): Promise<BootstrapResult> => {
                // SealBinding.InitializeShamir(threshold, totalShares, policy):
                // the desktop provisions PINs through its own settings, so the
                // PIN fields have no binding argument.
                return b.InitializeShamir(req.threshold, req.totalShares, req.policy ?? '') as Promise<BootstrapResult>;
            },
            unseal: async (secret: string): Promise<UnsealProgress> => {
                return b.Unseal(secret) as Promise<UnsealProgress>;
            },
            changePassphrase: async (current: string, next: string, soPin?: string): Promise<void> => {
                // SealBinding.ChangePassphrase(current, next, soPin): an empty
                // PIN binds none.
                await b.ChangePassphrase(current, next, soPin ?? '');
            },
            seal: async (soPin?: string): Promise<void> => {
                // SealBinding.Seal(soPin): an empty PIN binds none.
                await b.Seal(soPin ?? '');
            },
            status: async (): Promise<SealStatus> => {
                return b.Status() as Promise<SealStatus>;
            },
            clusterUnseal: async (): Promise<ClusterSeal> => {
                return b.ClusterUnseal() as Promise<ClusterSeal>;
            },
            enableEncryption: async (req: EnableEncryptionRequest): Promise<EnableEncryptionResponse> => {
                // The desktop Go SealBinding exposes a matching EnableEncryption
                // method that delegates to the SDK seal client.
                return b.EnableEncryption(toSnake(req)) as Promise<EnableEncryptionResponse>;
            },
            generateRecoveryKeys: async (req: RecoveryKeysGenerateRequest): Promise<RecoveryKeysInfo> => {
                // SealBinding.GenerateRecoveryKeys(threshold, policy, soPin):
                // an empty policy takes the server default, an empty PIN binds
                // none.
                return b.GenerateRecoveryKeys(req.threshold, req.policy ?? '', req.soPin ?? '') as Promise<RecoveryKeysInfo>;
            },
            recoveryStatus: async (): Promise<RecoveryKeyStatus> => {
                const resp = (await b.RecoveryStatus()) as { readonly hasKeys?: boolean } | null;
                return { hasKeys: resp?.hasKeys === true };
            },
            deleteRecoveryKeys: async (soPin?: string): Promise<void> => {
                // SealBinding.DeleteRecoveryKeys(soPin): an empty PIN binds none.
                await b.DeleteRecoveryKeys(soPin ?? '');
            },
        };
    }

    // -----------------------------------------------------------------------
    // Embedded Server
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get embeddedServer(): EmbeddedServerClient {
        const b = wrapBindings(getBindings().main.EmbeddedServerBinding);
        return {
            startEmbedded: async (config: EmbeddedConfig): Promise<void> => {
                await b.StartEmbedded(config);
                this.embedded.running = true;
            },
            stopEmbedded: async (): Promise<void> => {
                await b.StopEmbedded();
                this.embedded.running = false;
            },
            isEmbedded: (): boolean => {
                return this.embedded.running;
            },
            hasSavedConfig: async (): Promise<boolean> => {
                return b.HasSavedConfig() as Promise<boolean>;
            },
            restoreEmbedded: async (): Promise<void> => {
                await b.RestoreEmbedded();
                this.embedded.running = true;
            },
            savedConfig: async (): Promise<EmbeddedConfig> => {
                return (await b.SavedConfig()) as EmbeddedConfig;
            },
            clearSavedConfig: async (): Promise<void> => {
                await b.ClearSavedConfig();
            },
        };
    }

    // -----------------------------------------------------------------------
    // Daemon
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get daemon(): DaemonClient {
        const b = wrapBindings(getBindings().main.DaemonBinding);
        return {
            startDaemon: async (configPath: string): Promise<void> => {
                await b.Start(configPath);
            },
            stopDaemon: async (): Promise<void> => {
                await b.Stop();
            },
            restartDaemon: async (configPath: string): Promise<void> => {
                await b.Restart(configPath);
            },
            daemonStatus: async (): Promise<DaemonStatus> => {
                return b.Status() as Promise<DaemonStatus>;
            },
            daemonLogs: async (maxLines: number): Promise<string> => {
                return b.GetLogs(maxLines) as Promise<string>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Tenants
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get tenants(): TenantClient {
        const b = wrapBindings(getBindings().main.TenantBinding);
        return {
            create: async (req: CreateTenantRequest): Promise<CreateTenantResponse> => {
                return b.Create(toSnake(req)) as Promise<CreateTenantResponse>;
            },
            get: async (tenantId: string): Promise<GetTenantResponse> => {
                return b.Get(tenantId) as Promise<GetTenantResponse>;
            },
            list: async (): Promise<ListTenantsResponse> => {
                return b.List() as Promise<ListTenantsResponse>;
            },
            delete: async (tenantId: string): Promise<void> => {
                await b.Delete(tenantId);
            },
            update: async (tenantId: string, req: UpdateTenantRequest): Promise<UpdateTenantResponse> => {
                return b.Update(tenantId, toSnake(req)) as Promise<UpdateTenantResponse>;
            },
            barrierInit: async (req: TenantBarrierInitRequest): Promise<TenantBarrierInitResponse> => {
                // The desktop TenantBinding.BarrierInit returns only an error;
                // it does not surface Shamir shares. Per-tenant Shamir share
                // capture is therefore a REST-transport-only flow. We honor the
                // interface contract by returning a minimal response synthesized
                // from the request for the non-Shamir strategies.
                const result = await b.BarrierInit(toSnake(req));
                if (result !== undefined && result !== null) {
                    return result as TenantBarrierInitResponse;
                }
                return { tenantId: req.tenantId, strategy: req.strategy ?? '' };
            },
            barrierUnseal: async (req: TenantBarrierUnsealRequest): Promise<void> => {
                // The binding decodes transport.TenantBarrierUnsealRequest,
                // whose key is []byte: base64, as on REST.
                await b.BarrierUnseal({ tenant_id: req.tenantId, key: encodeBase64Utf8(req.key) });
            },
            barrierStatus: async (tenantId: string): Promise<TenantBarrierStatusResponse> => {
                return b.BarrierStatus(tenantId) as Promise<TenantBarrierStatusResponse>;
            },
            barrierSeal: async (tenantId: string): Promise<void> => {
                await b.BarrierSeal(tenantId);
            },
            listDeleted: async (req?: ListDeletedTenantsRequest): Promise<ListDeletedTenantsResponse> => {
                // The binding decodes transport.ListDeletedTenantsRequest
                // ({page_size, page_token}) and answers its response, whose
                // records are under "tombstones" as on REST.
                const page = (await b.ListDeleted(toSnake(req ?? {}))) as ListDeletedTenantsResponse;
                return { ...page, tombstones: page.tombstones ?? [] };
            },
            reconcileDeleted: async (): Promise<ReconcileDeletedTenantsResponse> => {
                return b.ReconcileDeleted() as Promise<ReconcileDeletedTenantsResponse>;
            },
            updateQuotas: async (req: UpdateTenantQuotasRequest): Promise<UpdateTenantQuotasResponse> => {
                return b.UpdateQuotas(toSnake(req)) as Promise<UpdateTenantQuotasResponse>;
            },
            updateEntitlements: async (req: UpdateTenantEntitlementsRequest): Promise<UpdateTenantEntitlementsResponse> => {
                return b.UpdateEntitlements(toSnake(req)) as Promise<UpdateTenantEntitlementsResponse>;
            },
            addTrustAnchors: async (tenantId: string, certsPem: string): Promise<TrustAnchorList> => {
                return b.AddTrustAnchors(tenantId, certsPem) as Promise<TrustAnchorList>;
            },
            listTrustAnchors: async (tenantId: string): Promise<TrustAnchorList> => {
                return b.ListTrustAnchors(tenantId) as Promise<TrustAnchorList>;
            },
            removeTrustAnchor: async (tenantId: string, fingerprint: string): Promise<void> => {
                await b.RemoveTrustAnchor(tenantId, fingerprint);
            },
        };
    }

    // -----------------------------------------------------------------------
    // Volume Pools
    // -----------------------------------------------------------------------

    /**
     * @inheritdoc
     *
     * Served by main.VolumePoolBinding over the active connection's volume
     * pool client. The Go request structs carry camelCase json tags, so
     * request objects pass through unconverted; responses go through
     * wrapBindings, which turns the tenant page's `next_page_token` into
     * `nextPageToken`.
     */
    get abacPolicies(): ABACPolicyClient {
        const b = wrapErrors(getBindings().main.ABACPolicyBinding);
        return {
            create: async (policy: ABACPolicy): Promise<ABACPolicy> => {
                return b.Create(policy) as Promise<ABACPolicy>;
            },
            get: async (name: string, tenantId?: string): Promise<ABACPolicy> => {
                return b.Get(tenantId ?? '', name) as Promise<ABACPolicy>;
            },
            list: async (tenantId?: string): Promise<ABACPolicy[]> => {
                const resp = (await b.List(tenantId ?? '')) as { policies?: ABACPolicy[] | null } | null;
                return resp?.policies ?? [];
            },
            update: async (policy: ABACPolicy): Promise<ABACPolicy> => {
                return b.Update(policy) as Promise<ABACPolicy>;
            },
            delete: async (name: string, tenantId?: string): Promise<void> => {
                await b.Delete(tenantId ?? '', name);
            },
        };
    }

    get volumePools(): VolumePoolClient {
        const b = wrapBindings(getBindings().main.VolumePoolBinding);
        return {
            list: async (): Promise<ListVolumePoolsResponse> => {
                const pools = (await b.List()) as VolumePool[] | null;
                return { pools: pools ?? [] };
            },
            get: async (pool: string): Promise<VolumePoolDetail> => {
                return b.Get(pool) as Promise<VolumePoolDetail>;
            },
            create: async (req: CreateVolumePoolRequest): Promise<VolumePool> => {
                return b.Create(req) as Promise<VolumePool>;
            },
            update: async (pool: string, req: UpdateVolumePoolRequest): Promise<VolumePool> => {
                return b.Update(pool, { ...req, name: pool }) as Promise<VolumePool>;
            },
            delete: async (pool: string): Promise<void> => {
                await b.Delete(pool);
            },
            listTenants: async (
                pool: string,
                req: ListVolumePoolTenantsRequest = {},
            ): Promise<ListVolumePoolTenantsResponse> => {
                const page = (await b.ListTenants(
                    pool,
                    req.pageSize ?? 0,
                    req.pageToken ?? '',
                )) as ListVolumePoolTenantsResponse | null;
                return { tenants: page?.tenants ?? [], nextPageToken: page?.nextPageToken || undefined };
            },
            moveTenant: async (): Promise<VolumePoolMove> => {
                throw new NotImplementedError('volumePools.moveTenant');
            },
            getMove: async (): Promise<VolumePoolMove> => {
                throw new NotImplementedError('volumePools.getMove');
            },
            cancelMove: async (): Promise<VolumePoolMove> => {
                throw new NotImplementedError('volumePools.cancelMove');
            },
        };
    }

    // -----------------------------------------------------------------------
    // Server Config
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get config(): ServerConfigClient {
        const b = wrapBindings(getBindings().main.ConfigBinding);
        return {
            initialized: async (): Promise<ConfigInitializedResponse> => {
                return b.Initialized() as Promise<ConfigInitializedResponse>;
            },
            isEmbeddedAvailable: async (): Promise<boolean> => {
                return b.IsEmbeddedAvailable() as Promise<boolean>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Backups
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get backups(): BackupClient {
        const b = wrapBindings(getBindings().main.BackupBinding);
        return {
            create: async (req: BackupRequest): Promise<BackupInfo> => {
                return b.Create(toSnake(req)) as Promise<BackupInfo>;
            },
            list: async (): Promise<ListBackupsResponse> => {
                return b.List() as Promise<ListBackupsResponse>;
            },
            get: async (id: string): Promise<BackupInfo> => {
                return b.Get(id) as Promise<BackupInfo>;
            },
            delete: async (id: string): Promise<void> => {
                await b.Delete(id);
            },
            restore: async (req: RestoreRequest): Promise<RestoreResult> => {
                return b.Restore(toSnake(req)) as Promise<RestoreResult>;
            },
            verify: async (id: string): Promise<VerifyResult> => {
                return b.Verify(id) as Promise<VerifyResult>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Rebalance
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get rebalance(): RebalanceClient {
        const b = wrapBindings(getBindings().main.RebalanceBinding);
        return {
            getShardStats: async (shardId: number): Promise<ShardStatsResponse> => {
                return b.GetShardStats(shardId) as Promise<ShardStatsResponse>;
            },
            createPlan: async (req: RebalancePlanRequest): Promise<RebalancePlan> => {
                return b.CreatePlan(toSnake(req)) as Promise<RebalancePlan>;
            },
            execute: async (plan: RebalancePlan): Promise<RebalanceResult> => {
                return b.Execute(toSnake(plan)) as Promise<RebalanceResult>;
            },
            getImbalanceReport: async (): Promise<ImbalanceReport> => {
                return b.GetImbalanceReport() as Promise<ImbalanceReport>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Credentials
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get credentials(): CredentialClient {
        const b = wrapBindings(getBindings().main.CredentialBinding);
        return {
            submit: async (name: string, value: string): Promise<void> => {
                await b.Submit(name, value);
            },
            store: async (name: string, value: string): Promise<void> => {
                await b.Store(name, value);
            },
            retrieve: async (name: string): Promise<string> => {
                return b.Retrieve(name) as Promise<string>;
            },
            list: async (): Promise<string[]> => {
                return b.List() as Promise<string[]>;
            },
            strategy: async (): Promise<string> => {
                return b.Strategy() as Promise<string>;
            },
            delete: async (name: string): Promise<void> => {
                await b.Delete(name);
            },
            rotate: async (name: string, newValue: string, gracePeriodSeconds?: number): Promise<CredentialRotateResult> => {
                return b.Rotate(toSnake({
                    name,
                    newValue,
                    gracePeriodSeconds: gracePeriodSeconds ?? 0,
                })) as Promise<CredentialRotateResult>;
            },
            listVersions: async (name: string): Promise<CredentialVersionInfo[]> => {
                interface VersionsResponse { readonly versions: CredentialVersionInfo[] }
                const resp = await b.ListVersions(name) as VersionsResponse;
                return resp.versions ?? [];
            },
            retrieveVersion: async (name: string, version: number): Promise<string> => {
                return b.RetrieveVersion(name, version) as Promise<string>;
            },
            gcExpired: async (name: string): Promise<number> => {
                return b.GCExpired(name) as Promise<number>;
            },
        };
    }

    /** @inheritdoc */
    get dek(): DEKClient {
        const b = wrapBindings(getBindings().main.TenantBinding);
        return {
            status: async (tenantId?: string): Promise<TenantDEKStatus> => {
                return b.DEKStatus(tenantId ?? '') as Promise<TenantDEKStatus>;
            },
            rotate: async (tenantId?: string): Promise<TenantDEKStatus> => {
                return b.DEKRotate(tenantId ?? '') as Promise<TenantDEKStatus>;
            },
            retire: async (version: number, tenantId?: string): Promise<TenantDEKStatus> => {
                return b.DEKRetire(tenantId ?? '', version) as Promise<TenantDEKStatus>;
            },
            rewrap: async (req: TenantDEKRewrapRequest): Promise<TenantDEKRewrapResult> => {
                return b.DEKRewrap(req.tenantId ?? '', req.ciphertext, req.aad ?? '') as Promise<TenantDEKRewrapResult>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Audit
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get audit(): AuditQueryClient {
        const b = wrapBindings(getBindings().main.AuditBinding);
        return {
            query: async (f: AuditFilter = {}): Promise<AuditPage> => {
                return b.Query(toSnake(f)) as Promise<AuditPage>;
            },
            verifyChain: async (): Promise<AuditVerifyResult> => {
                // transport.AuditVerifyResult carries json tags, so the
                // binding's keys are already the REST wire keys.
                return (await b.VerifyChain()) as AuditVerifyResult;
            },
            verifyReplicatedChain: async (tenantId?: string): Promise<ChainContinuityResult> => {
                // transport.ChainContinuityResult carries json tags; fill the
                // same defaults rest.ts does so both clients answer one shape.
                const wire = ((await b.VerifyReplicatedChain(tenantId ?? '')) ?? {}) as {
                    verified?: boolean;
                    reason?: string;
                    records?: number;
                    head?: number;
                    low?: number;
                    genesis?: boolean;
                };
                return {
                    verified: wire.verified === true,
                    ...(wire.reason ? { reason: wire.reason } : {}),
                    records: wire.records ?? 0,
                    head: wire.head ?? 0,
                    low: wire.low ?? 0,
                    genesis: wire.genesis === true,
                };
            },
        };
    }

    /** @inheritdoc */
    get vlog(): VlogClient {
        // Every VlogBinding method takes the database first, like the KV,
        // time-series and vector bindings, so a log is scoped per database.
        const b = withDatabaseArg(wrapBindings(getBindings().main.VlogBinding), this.activeDatabase);
        return {
            create: async (req: VlogCreateRequest) => b.Create(toSnake(req)) as Promise<VlogCreateResult>,
            list: async () => b.List() as Promise<VlogListResult>,
            append: async (req: VlogAppendRequest) => b.Append(toSnake(req)) as Promise<VlogAppendResult>,
            get: async (req: VlogGetRequest) => b.Get(toSnake(req)) as Promise<VlogGetResult>,
            proveInclusion: async (req: VlogInclusionRequest) =>
                b.ProveInclusion(toSnake(req)) as Promise<VlogInclusionProof>,
            proveConsistency: async (req: VlogConsistencyRequest) =>
                b.ProveConsistency(toSnake(req)) as Promise<VlogConsistencyProof>,
            head: async (log: string) => b.Head({ log }) as Promise<VlogHead>,
            signHead: async (log: string) => b.SignHead({ log }) as Promise<VlogSignHeadResult>,
            rotateKey: async (req: VlogRotateKeyRequest) =>
                b.RotateKey(toSnake(req)) as Promise<VlogRotateKeyResult>,
            expireBodies: async (req: VlogExpireRequest) =>
                b.ExpireBodies(toSnake(req)) as Promise<VlogExpireResult>,
        };
    }

    /** @inheritdoc */
    get embedding(): EmbeddingClient {
        // The embedding service is node-wide: no EmbeddingBinding method
        // takes a database, so calls are not scoped to the active one.
        const b = wrapBindings(getBindings().main.EmbeddingBinding);
        return {
            embed: async (req: EmbedRequest) => b.Embed(toSnake(req)) as Promise<EmbedResponse>,
            batchEmbed: async (req: BatchEmbedRequest) =>
                b.BatchEmbed(toSnake(req)) as Promise<BatchEmbedResponse>,
            listModels: async (provider?: string) =>
                b.ListModels(provider ?? '') as Promise<ListEmbeddingModelsResponse>,
        };
    }

    // -----------------------------------------------------------------------
    // Connection Manager
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get connectionManager(): ConnectionManagerClient {
        const b = wrapBindings(getBindings().main.ConnectionManagerBinding);
        return {
            listProfiles: async (): Promise<ConnectionProfile[]> => {
                return b.ListProfiles() as Promise<ConnectionProfile[]>;
            },
            saveProfile: async (profile: ConnectionProfile): Promise<void> => {
                await b.SaveProfile(profile);
            },
            deleteProfile: async (id: string): Promise<void> => {
                await b.DeleteProfile(id);
            },
            connect: async (profileId: string): Promise<ConnectionState> => {
                return b.Connect(profileId) as Promise<ConnectionState>;
            },
            disconnect: async (profileId: string): Promise<void> => {
                await b.Disconnect(profileId);
            },
            getState: async (profileId: string): Promise<ConnectionState | null> => {
                return b.GetState(profileId) as Promise<ConnectionState | null>;
            },
            setActive: async (profileId: string): Promise<void> => {
                await b.SetActive(profileId);
            },
            getActiveProfileId: async (): Promise<string> => {
                return b.GetActiveProfileID() as Promise<string>;
            },
            isEmbeddedAvailable: async (): Promise<boolean> => {
                return b.IsEmbeddedAvailable() as Promise<boolean>;
            },
        };
    }

    // -----------------------------------------------------------------------
    // Share-holder administration (delegates to the Go OfficerBinding)
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get officers(): OfficerClient {
        const b = wrapBindings(getBindings().main.OfficerBinding);
        // A HolderScope selects the barrier: the system barrier in a domain,
        // a tenant's barrier, or a database's barrier.
        const system = (domain?: string): Record<string, unknown> => ({ domain: domain ?? 'unseal' });
        const tenant = (tenantId: string): Record<string, unknown> => ({ tenant_id: tenantId });
        const database = (name: string): Record<string, unknown> => ({ database: name });
        const list = async (scope: Record<string, unknown>): Promise<OfficerStatus[]> =>
            (((await b.ListHolders(scope)) ?? []) as OfficerStatus[]).map(normalizeOfficerStatus);
        return {
            registerOfficer: async (req: OfficerRegisterRequest): Promise<OfficerRegisterResponse> => {
                return b.RegisterHolder(system('unseal'), holderEnrolmentWire(req)) as Promise<OfficerRegisterResponse>;
            },
            registerRecoveryOfficer: async (req: OfficerRegisterRequest): Promise<OfficerRegisterResponse> => {
                return b.RegisterHolder(system('recovery'), holderEnrolmentWire(req)) as Promise<OfficerRegisterResponse>;
            },
            listOfficers: async (): Promise<OfficerStatus[]> => list(system('unseal')),
            startRekey: async (req: RekeyStartRequest): Promise<QuorumRound> => {
                return b.StartRekey({ ...system(req.domain), ...toSnake({ threshold: req.threshold, policy: req.policy, soPin: req.soPin }) }) as Promise<QuorumRound>;
            },
            revokeOfficer: async (req: OfficerRevokeRequest): Promise<QuorumRound> => {
                return b.RevokeHolder({ ...system(req.domain), ...toSnake({ username: req.username, threshold: req.threshold ?? 0, soPin: req.soPin }) }) as Promise<QuorumRound>;
            },
            registerTenantOfficer: async (req: TenantOfficerRegisterRequest): Promise<OfficerRegisterResponse> => {
                return b.RegisterHolder(tenant(req.tenantId), holderEnrolmentWire(req)) as Promise<OfficerRegisterResponse>;
            },
            listTenantOfficers: async (tenantId: string): Promise<OfficerStatus[]> => list(tenant(tenantId)),
            startTenantRekey: async (req: TenantRekeyStartRequest): Promise<QuorumRound> => {
                return b.StartRekey({ ...tenant(req.tenantId), threshold: req.threshold, policy: req.policy }) as Promise<QuorumRound>;
            },
            revokeTenantOfficer: async (req: TenantOfficerRevokeRequest): Promise<QuorumRound> => {
                return b.RevokeHolder({ ...tenant(req.tenantId), username: req.username, threshold: req.threshold ?? 0 }) as Promise<QuorumRound>;
            },
            registerDatabaseOfficer: async (req: DatabaseOfficerRegisterRequest): Promise<OfficerRegisterResponse> => {
                return b.RegisterHolder(database(req.database), holderEnrolmentWire(req)) as Promise<OfficerRegisterResponse>;
            },
            listDatabaseOfficers: async (name: string): Promise<OfficerStatus[]> => list(database(name)),
            initializeDatabaseShamir: async (req: DatabaseShamirInitializeRequest): Promise<DatabaseShamirInitializeResponse> => {
                return b.InitializeDatabaseShamir(req.database, req.policy ?? '') as Promise<DatabaseShamirInitializeResponse>;
            },
            startDatabaseRekey: async (req: DatabaseRekeyStartRequest): Promise<QuorumRound> => {
                return b.StartRekey({ ...database(req.database), threshold: req.threshold, policy: req.policy }) as Promise<QuorumRound>;
            },
            revokeDatabaseOfficer: async (req: DatabaseOfficerRevokeRequest): Promise<QuorumRound> => {
                return b.RevokeHolder({ ...database(req.database), username: req.username, threshold: req.threshold ?? 0 }) as Promise<QuorumRound>;
            },
            unenrolDatabaseOfficer: async (req: DatabaseOfficerUnenrolRequest): Promise<void> => {
                await b.UnenrolDatabaseHolder(req.database, req.username);
            },
        };
    }

    // -----------------------------------------------------------------------
    // Ceremony
    // -----------------------------------------------------------------------

    /** @inheritdoc */
    get ceremony(): CeremonyClient {
        const b = wrapBindings(getBindings().main.CeremonyBinding);
        return {
            initialize: async (req: CeremonyInitializeRequest): Promise<CeremonyInitializeResponse> => {
                // officers is rendered field by field via
                // ceremonyOfficerWire, not through toSnake's deep
                // camelCase->snake_case conversion: a factor's params
                // belong to the factor and must never be re-cased (see
                // ceremonyOfficerWire, holderEnrolmentWire). secret is the
                // one remaining field needing a VALUE transform, not only
                // a key one: the Go field is []byte so the server can
                // zeroize it after use, and encoding/json renders []byte as
                // base64 (see seal.initialize's identical treatment).
                const { officers, secret, ...flat } = req;
                const payload = toSnake(flat) as Record<string, unknown>;
                if (secret) payload.secret = encodeBase64Utf8(secret);
                if (officers && officers.length > 0) {
                    payload.officers = officers.map(ceremonyOfficerWire);
                }
                const resp = await b.Initialize(payload) as CeremonyInitializeResponse;
                // admin_key_pem is base64 on the wire for the same reason;
                // decoded back to plain PEM text here so the caller never
                // deals with base64 either way.
                return resp.adminKeyPem
                    ? { ...resp, adminKeyPem: decodeBase64Utf8(resp.adminKeyPem) }
                    : resp;
            },
            status: async (): Promise<CeremonyStatusResponse> => {
                return b.Status() as Promise<CeremonyStatusResponse>;
            },
            signCSR: async (req: CeremonySignCSRRequest): Promise<CeremonySignCSRResponse> => {
                return b.SignCSR(toSnake(req)) as Promise<CeremonySignCSRResponse>;
            },
        };
    }
}
