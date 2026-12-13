// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

import type { Page } from "@playwright/test";
import { test as base } from "./api-guard.ts";

/** Minimal database info for mock responses. */
export interface MockDatabaseInfo {
  name: string;
  backend: string;
  status: string;
  /** Wire protocol configuration — matches SDK DatabaseInfo.protocol field. */
  protocol?: {
    mysql: boolean;
    postgresql: boolean;
    etcd?: { enabled: boolean; listenAddr: string; advertiseClientUrls?: string[] };
  };
  /** Replication factor of a dedicated-raft database. Absent/zero for non-raft. */
  replicas?: number;
  /** The database's dedicated store, which a barrier needs. */
  data_dir?: string;
  /** The per-database barrier, as DatabaseInfo carries it; never a secret. */
  barrier?: { enabled: boolean; mode: string; sharesRequired?: number; sharesTotal?: number };
}

/** Minimal tenant info for mock responses. */
export interface MockTenantInfo {
  id: string;
  name: string;
  quotas?: {
    max_databases: number;
    max_raft_groups: number;
    max_replicas_per_group: number;
    max_total_replicas: number;
    max_dedicated_wal_groups: number;
    max_collections: number;
    max_keys: number;
    max_storage_bytes: number;
    max_database_size_bytes: number;
    max_users: number;
    max_roles: number;
    max_certificates: number;
    max_backups: number;
    max_vector_dims: number;
    max_ts_metrics: number;
  } | null;
  entitlements?: {
    allowed_isolation_modes?: string[];
    allow_dedicated_raft?: boolean;
    allow_volume_storage?: boolean;
    allow_system_managed_barrier?: boolean;
    allow_dedicated_wal?: boolean;
  } | null;
  isolation_type?: string;
  /** Operational status; the server always sends it (absent = "active" here). */
  status?: "active" | "suspended" | "disabled";
  description?: string;
  metadata?: Record<string, string>;
  created_at: string;
  updated_at: string;
}

/** One retired tenant id, as GET /v1/tenants/deleted/list returns it. */
export interface MockDeletedTenant {
  id: string;
  name?: string;
  isolation_type?: string;
  volume_pool?: string;
  created_at?: string;
  deleted_at: string;
}

/** The report POST /v1/tenants/deleted/reconcile answers with. */
export interface MockReconcileReport {
  inspected: number;
  reclaimed?: { tenant_id: string; path: string }[];
  skipped?: { tenant_id: string; path?: string; reason: string }[];
  failed?: { tenant_id: string; op: string; path?: string; error: string }[];
}

/** Minimal mock trust anchor for mock responses. */
/** Mock standing delegation policy mirroring transport.DelegationPolicy. */
export interface MockDelegationPolicy {
  tenantID: string;
  principal: string;
  scope: string[];
  ttl: string;
}

export interface MockTrustAnchor {
  fingerprint: string;
  subject: string;
  not_before: string;
  not_after: string;
  cert_pem: string;
  added_at: string;
}

/** Minimal mock officer status for mock responses. */
/**
 * A share holder as the Go OfficerBinding returns it: transport.OfficerStatus,
 * snake_case per its json tags. A never-claimed holder carries Go's zero time.
 */
export interface MockOfficerStatus {
  username: string;
  role: "so" | "custodian";
  cert_thumbprint: string;
  share_index: number;
  designated: string;
  factors: string[];
  encryption_kem: string;
  enrolled_at: string;
  claimed_at: string;
  share_pending: boolean;
}

/** Go's zero time.Time, which a never-claimed holder's claimed_at carries. */
export const GO_ZERO_TIME = "0001-01-01T00:00:00Z";

/** Mock state that controls binding responses. */
export interface MockState {
  isFirstRun: boolean;
  /**
   * The caller's own effective permissions RoleBinding.ListOwnPermissions
   * returns (the my-permissions page); absent, a default admin's set.
   */
  ownPermissions?: Array<{ name: string; resource: string; action: string; scope: string }>;
  wizardState: Record<string, unknown> | null;
  configInitialized: boolean;
  /**
   * CeremonyBinding.Status override. Unset reports "operational" with the
   * mock pin once configured ("awaiting_init" before).
   */
  ceremonyStatus?: { state: string; spkiPin?: string };
  /** Server topology mode — controls whether the Cluster nav item is visible. */
  serverMode: "standalone" | "raft";
  /**
   * Saved-profile connection type returned by ListProfiles. The AdminNav
   * Daemon item only renders for "external" profiles (embedded servers run
   * qrdbd in-process — there is no OS process to start/stop). Defaults to
   * "embedded" when omitted.
   */
  profileType?: "embedded" | "external";
  /**
   * The SO PIN each SealBinding.Seal call received, in order. The mock
   * appends to it, so a test can assert the PIN the Seal Manager sent.
   */
  sealSoPins?: string[];
  /**
   * Whether a barrier recovery key exists. SealBinding.GenerateRecoveryKeys
   * sets it and DeleteRecoveryKeys clears it; the real server refuses a
   * second generation while a key exists.
   */
  recoveryKeys?: boolean;
  sealStatus: {
    sealed: boolean;
    initialized: boolean;
    sharesRequired: number;
    sharesProvided: number;
    sharesTotal: number;
    strategy?: string;
    /** The node barrier's cluster seal state (SealStatus.clusterSeal). */
    clusterSeal?: {
      active: boolean;
      sealed: boolean;
      epoch: number;
      principal?: string;
      principalTenant?: string;
      node?: string;
      at?: string;
      local?: string;
    };
    /** The node barrier's cluster migration (SealStatus.clusterMigration). */
    clusterMigration?: {
      unconfirmed?: boolean;
      target?: string;
      generation?: number;
      acked: number;
      total: number;
      nodes?: {
        nodeId: string;
        step?: string;
        phase?: string;
        attempts?: number;
        detail?: string;
      }[];
    };
    /**
     * The desktop binding's answer for a node the cluster seal holds
     * (SealStatus.clusterHeld): the node refused status with 503 SEALED, so
     * SealBinding.Status reports {sealed: true, initialized: true,
     * clusterHeld: true} and nothing else.
     */
    clusterHeld?: boolean;
    /**
     * A node started with seal.enabled: false (SealStatus.sealDisabled): it
     * answers strategy "none", initialized and unsealed, with no barrier.
     */
    sealDisabled?: boolean;
  };
  unsealProgress: {
    sealed: boolean;
    sharesProvided: number;
    sharesRequired: number;
  };
  embeddedRunning: boolean;
  configDir: string;
  databases: MockDatabaseInfo[];
  tenants: MockTenantInfo[];
  /** Enrolled unseal-domain holders of the system barrier. */
  officers: MockOfficerStatus[];
  /** Enrolled recovery-domain holders of the system barrier. */
  recoveryOfficers?: MockOfficerStatus[];
  /** Enrolled holders of each tenant barrier, keyed by tenant ID. */
  tenantOfficers?: Record<string, MockOfficerStatus[]>;
  /** Enrolled holders of each Shamir database barrier, keyed by database. */
  databaseOfficers?: Record<string, MockOfficerStatus[]>;
  /**
   * Whether the server can build a per-database Shamir barrier: false models a
   * node whose database barrier manager has no share-holder custody wired,
   * which refuses a Shamir create with ShamirCustodyNotConfiguredError.
   * Absent means it can.
   */
  databaseShamirCustody?: boolean;
  /**
   * AdminBinding.Capabilities' `etcd`: whether the binary has the etcd v3
   * protocol compiled in. Defaults to true.
   */
  capabilitiesEtcd?: boolean;
  /**
   * When each database barrier was first initialized, keyed by database: a
   * passphrase barrier at its create, a Shamir barrier when its custody is
   * initialized. A database absent here has never been initialized, and
   * DatabaseBinding.BarrierStatus reports the Go zero time for it.
   */
  databaseBarrierInitializedAt?: Record<string, string>;
  /**
   * The passphrase of each passphrase-barrier database, keyed by database:
   * DatabaseBinding.Unseal refuses any other secret. A database absent here
   * unseals with any secret.
   */
  databasePassphrases?: Record<string, string>;
  /**
   * Databases whose DatabaseBinding.Seal seals the barrier and then returns
   * the drain timeout (quiesce.DrainTimeoutError), as DatabaseService does
   * when in-flight work outlives the drain: the database is sealed although
   * the call failed.
   */
  databaseSealDrainTimeout?: string[];
  /**
   * Collections (and their documents, keyed by id) the mock starts with.
   * The collection stores live in the page, so a spec that reloads seeds
   * its data here: the seed is applied again on every load.
   */
  seedCollections?: {
    database: string;
    name: string;
    documents: Record<string, Record<string, unknown>>;
  }[];
  /**
   * Per-tenant barrier state keyed by tenant ID (for the per-tenant unseal
   * tests). Tenants without an entry report "barrier not initialized" from
   * BarrierStatus / BarrierUnseal.
   */
  tenantBarriers?: Record<string, MockTenantBarrierState>;
  /** Retired tenant ids, in listing order. Delete appends to it. */
  deletedTenants?: MockDeletedTenant[];
  /** The report the next ReconcileDeleted answers; defaults to an empty pass. */
  reconcileReport?: MockReconcileReport;
  /** Per-tenant trust anchors keyed by tenant ID (default: none registered). */
  trustAnchors?: Record<string, MockTrustAnchor[]>;
  /**
   * The connected caller's tenant. When set, the TenantBinding trust-anchor
   * mocks reject a call for any other tenant, as tenant.Confine does on the
   * server, and the delegation-policy mocks act on this tenant. Unset keeps
   * the trust-anchor mocks answering for every tenant.
   */
  callerTenant?: string;
  /**
   * The caller's tenant's standing delegation policies
   * (CertBinding.ListDelegationPolicies). Each carries its own tenantID.
   */
  delegationPolicies?: MockDelegationPolicy[];
  /**
   * When true, MVCCBinding.RestoreToRevision's mock reports the FIRST
   * planned change of the next non-dry-run, non-Force apply as a conflict
   * (left unapplied) instead of applying it -- deterministically exercising
   * KVExplorer's conflict / "Retry with Force" UI path. A Force retry always
   * applies unconditionally regardless of this flag, matching real restore
   * semantics. See wails-mock.ts's MVCCBinding.RestoreToRevision.
   */
  restoreSimulateConflict?: boolean;
  /**
   * Databases whose store keeps no revisions: MVCCBinding.CurrentRevision
   * answers 501 when called with one of them.
   */
  noRevisionDatabases?: string[];
  /**
   * RoleBinding.Reconcile's report, in the Go binding's snake_case JSON
   * (transport.ReconcileRolesResponse). Unset reports agreement: the
   * requested tenant ("default" when none) with no changed role.
   */
  roleReconcileReport?: {
    tenant_id: string;
    roles?: {
      role_id: string;
      name: string;
      created: boolean;
      added?: string[];
      removed?: string[];
    }[];
  };
  /**
   * RoleBinding.ReconcileAllTenants's report
   * (transport.ReconcileAllTenantsRolesResponse). Unset reports one tenant,
   * "system", in agreement.
   */
  roleReconcileAllReport?: {
    tenants?: MockState["roleReconcileReport"][];
    skipped?: { tenant_id: string; reason: string; detail?: string }[];
    failed?: { tenant_id: string; error: string }[];
  };
  /**
   * Every reconcile call the mock received, in order: "Reconcile:<tenant>"
   * (empty tenant = the caller's own) or "ReconcileAllTenants".
   */
  roleReconcileCalls?: string[];
  /**
   * The tenant the session's user belongs to. UserBinding.List with no
   * tenant lists it, as pkg/user ListUsers lists the caller's effective
   * tenant. Absent, a list with no tenant returns every tenant's users.
   */
  callerTenant?: string;
  errors: Record<string, string>;
}

/** Mock per-tenant barrier state mirroring tenant.TenantBarrierStatus. */
export interface MockTenantBarrierState {
  sealed: boolean;
  initialized: boolean;
  strategy: string;
  shamir_threshold?: number;
  shamir_total?: number;
  /** The passphrase a passphrase-held tenant barrier unseals with. */
  passphrase?: string;
}

/** Default mock state for a fresh first-run scenario. */
export const defaultMockState: MockState = {
  isFirstRun: true,
  wizardState: null,
  configInitialized: false,
  serverMode: "standalone",
  sealStatus: {
    sealed: false,
    initialized: false,
    sharesRequired: 0,
    sharesProvided: 0,
    sharesTotal: 0,
  },
  unsealProgress: {
    sealed: true,
    sharesProvided: 0,
    sharesRequired: 2,
  },
  embeddedRunning: false,
  configDir: "/mock/config/dir",
  databases: [],
  tenants: [],
  officers: [],
  errors: {},
};

/**
 * Mock state for a second-launch embedded scenario. The wizard has
 * already been completed with embedded mode, so the auto-start flow
 * in App.svelte will load the wizard state and call startEmbedded().
 */
export const secondLaunchEmbeddedState: MockState = {
  isFirstRun: false,
  wizardState: {
    completed: true,
    serverMode: "embedded",
    embeddedConfig: {
      storageBackend: "pebble",
      // Note: wizardState.serverMode is the wizard's own field, distinct from
      // MockState.serverMode which controls the AdminNav cluster visibility.
      dataDir: "/mock/data/dir",
      raftEnabled: false,
    },
  },
  configInitialized: true,
  serverMode: "standalone",
  sealStatus: {
    sealed: false,
    initialized: true,
    // A real initialized barrier always has a sealing strategy. The Seal
    // Manager treats a missing/"none" strategy as "encryption not configured"
    // and hides the seal controls, so the default initialized state models a
    // passphrase-protected (single-admin sealable) barrier.
    strategy: "passphrase",
    sharesRequired: 0,
    sharesProvided: 0,
    sharesTotal: 0,
  },
  unsealProgress: {
    sealed: true,
    sharesProvided: 0,
    sharesRequired: 2,
  },
  embeddedRunning: false,
  configDir: "/mock/config/dir",
  databases: [],
  tenants: [
    {
      id: "default",
      name: "Default Tenant",
      quotas: null,
      created_at: "2026-01-01T00:00:00Z",
      updated_at: "2026-01-01T00:00:00Z",
    },
  ],
  officers: [],
  errors: {},
};

/**
 * Mock state for a raft cluster scenario. The Cluster admin nav item is only
 * visible when serverMode is "raft". Use this state for all cluster-specific
 * tests so that the Cluster sidebar item renders.
 */
export const raftClusterState: MockState = {
  ...secondLaunchEmbeddedState,
  serverMode: "raft",
};

/**
 * Mock state for a second-launch EXTERNAL-server scenario. The saved profile
 * is type "external", so the AdminNav Daemon item renders (the Daemon panel
 * manages the external qrdbd OS process). Use this for Daemon admin tests.
 */
export const secondLaunchExternalState: MockState = {
  ...secondLaunchEmbeddedState,
  profileType: "external",
};

/**
 * Mock state for a Shamir-mode barrier with pre-registered officers.
 * Used by tests that exercise the Security Officers panel in SealManager.
 */
export const shamirSealState: MockState = {
  ...secondLaunchEmbeddedState,
  sealStatus: {
    sealed: false,
    initialized: true,
    strategy: "shamir",
    sharesRequired: 3,
    sharesProvided: 0,
    sharesTotal: 5,
  },
  officers: [
    {
      username: "alice",
      role: "so",
      cert_thumbprint: "aabbcc",
      share_index: 1,
      designated: "mtls",
      factors: ["mtls"],
      encryption_kem: "dhkem-p256",
      enrolled_at: "2026-01-01T00:00:00Z",
      claimed_at: "2026-01-02T00:00:00Z",
      share_pending: false,
    },
    {
      username: "bob",
      role: "custodian",
      cert_thumbprint: "ddeeff",
      share_index: 2,
      designated: "mtls",
      factors: ["mtls", "fido2"],
      encryption_kem: "dhkem-x25519",
      enrolled_at: "2026-01-01T00:00:00Z",
      claimed_at: GO_ZERO_TIME,
      share_pending: true,
    },
  ],
};

/**
 * Injects mock Wails bindings into the page before the app loads.
 * The mock reads from `window.__QRDB_MOCK_STATE__` which tests can
 * update via `page.evaluate()`.
 */
async function injectWailsMock(page: Page, state: MockState): Promise<void> {
  await page.addInitScript((initialState: MockState) => {
    // Store mock state on window for runtime access
    const w = window as unknown as Record<string, unknown>;
    w.__QRDB_MOCK_STATE__ = JSON.parse(JSON.stringify(initialState));

    function getState(): MockState {
      return w.__QRDB_MOCK_STATE__ as MockState;
    }

    // tenant.Confine: with a callerTenant set, a request naming another
    // tenant is refused for every caller (no system-tenant lift).
    function confineToCaller(requested: string, op: string): void {
      const caller = getState().callerTenant;
      if (caller !== undefined && requested !== "" && requested !== caller) {
        throw new Error(
          `tenant: cross-tenant access denied: identity tenant "${caller}" cannot ${op} of tenant "${requested}"`,
        );
      }
    }

    // Wraps body in PEM armour of the given block type. It lives inside the
    // init script because Playwright serialises this function into the page,
    // so it cannot reach module scope. Assembling the armour at run time
    // keeps a literal private-key header out of the source, which secret
    // scanners flag even on a placeholder.
    function pemArmour(blockType: string, body: string): string {
      return `-----BEGIN ${blockType}-----\n${body}\n-----END ${blockType}-----`;
    }

    function maybeReject(method: string): void {
      const s = getState();
      if (s.errors[method]) {
        // The Wails runtime rejects a Go error as its message string, not
        // an Error; the SDK must normalize it.
        throw s.errors[method];
      }
    }

    // maybeHold keeps a call a test holds (holdCall) in flight until the
    // test releases it (releaseCall), counting every call that arrives.
    async function maybeHold(method: string): Promise<void> {
      const w = window as unknown as {
        __QRDB_MOCK_HOLDS__?: Record<string, { calls: number; gate: Promise<void> }>;
      };
      const hold = w.__QRDB_MOCK_HOLDS__?.[method];
      if (hold === undefined) return;
      hold.calls += 1;
      await hold.gate;
    }

    // noteMvccDatabase records which database each MVCCBinding call was
    // scoped to ("" is the connection's default database).
    function noteMvccDatabase(method: string, database: string): void {
      const w = window as unknown as {
        __QRDB_MOCK_MVCC_CALLS__?: Array<{ method: string; database: string }>;
      };
      (w.__QRDB_MOCK_MVCC_CALLS__ ??= []).push({ method, database });
    }

    // settingsEnvelope unwraps a database settings request the way the Go
    // binding decodes it: the config sits under one key ({raft: {...}}). A
    // bare config object fails, as it does against the real binding, where
    // its fields would decode into nothing.
    function settingsEnvelope(method: string, req: unknown, key: string): unknown {
      if (
        typeof req !== "object" ||
        req === null ||
        Object.keys(req).length !== 1 ||
        !(key in req)
      ) {
        throw new Error(`${method}: request must be {${key}: {...}}`);
      }
      return (req as Record<string, unknown>)[key];
    }

    // Stateful in-memory stores for CRUD bindings
    // kvStore, revisionHistory, kvLeaseBindings, leaseStore, mvccRevision
    // and compactedRevision hold the keyspace of the database the current
    // KV/MVCC/Lease call is scoped to; useDatabase() swaps them, so each
    // database keeps its own store as it does on a real server.
    let kvStore = new Map<string, string>();

    // The platform's node-keyspace compaction policy, as AdminBinding holds
    // it: null when none is set.
    type CompactionPolicy = { mode?: string; retainRevisions?: number; retainPeriod?: string };
    let nodeCompaction: CompactionPolicy | null = null;

    // Shared MVCC revision history, bridging KVBinding (used by the
    // KVExplorer's ordinary Create/Edit/Delete workflow) and MVCCBinding
    // (used by its "As of revision" browse and Restore workflow), so a
    // plain kv.put/kv.delete is visible to mvcc.range(..., {revision}) and
    // mvcc.restoreToRevision(...) exactly as a real raft.sm_type: mvcc
    // daemon would record it -- one monotonic revision counter shared by
    // every write, KV or MVCC. Each key's history is an ordered list of
    // (revision, value) entries; value === null marks a delete.
    let mvccRevision = 0;
    // Highest revision MVCCBinding.Compact has discarded history up to; a
    // GetAtRevision below it fails as a compacted read does on a real daemon.
    let compactedRevision = 0;
    let revisionHistory = new Map<string, Array<{ revision: number; value: string | null }>>();

    /** Records a write (value !== null) or delete (value === null) for key, bumping the shared revision counter, and returns the new revision. */
    function recordRevision(key: string, value: string | null): number {
      mvccRevision++;
      const hist = revisionHistory.get(key) ?? [];
      hist.push({ revision: mvccRevision, value });
      revisionHistory.set(key, hist);
      return mvccRevision;
    }

    /** Reconstructs key's value as of `revision` (inclusive), or null when the key did not exist yet, or was deleted, by that revision. */
    function valueAtRevision(key: string, revision: number): string | null {
      const hist = revisionHistory.get(key);
      if (!hist) return null;
      let result: string | null = null;
      for (const entry of hist) {
        if (entry.revision > revision) break;
        result = entry.value;
      }
      return result;
    }

    /** The ModRevision of key's most recent write/delete, or 0 if it has no history. */
    function currentModRevision(key: string): number {
      const hist = revisionHistory.get(key);
      return hist && hist.length > 0 ? hist[hist.length - 1].revision : 0;
    }

    /** Decodes a base64 UTF-8 string, mirroring sdk/typescript/src/transform.ts's decodeBase64Utf8 (the wire encoding restoreToRevision's prefix/keys/changes[].key fields use). */
    function decodeB64(b64: string): string {
      const binary = atob(b64);
      const bytes = new Uint8Array(binary.length);
      for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
      return new TextDecoder().decode(bytes);
    }

    /** Encodes a UTF-8 string to base64, mirroring sdk/typescript/src/transform.ts's encodeBase64Utf8. */
    function encodeB64(text: string): string {
      const bytes = new TextEncoder().encode(text);
      let binary = "";
      for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
      return btoa(binary);
    }

    // Cert store: serial → cert record
    let certSerialCounter = 1000;
    const certStore = new Map<
      string,
      {
        serial: string;
        username: string;
        tenantID: string;
        issuedAt: string;
        expiresAt: string;
        revoked: boolean;
      }
    >();

    // Daemon state
    const daemonState = {
      running: false,
      pid: null as number | null,
      logFile: null as string | null,
      logs: [] as string[],
    };

    // Backup store: id -> BackupInfo (snake_case wire shape)
    const backupStore = new Map<
      string,
      {
        id: string;
        timestamp: string;
        size: number;
        shard_count: number;
        status: string;
        checksum: string;
        destination: string;
        compression: string;
        encryption: string;
      }
    >();
    let backupCounter = 0;

    // Lock store: key -> LockInfo (camelCase wire shape; matches LockInfo type)
    const lockStore = new Map<
      string,
      {
        key: string;
        fencingToken: number;
        leaseId: number;
        holderId: string;
        reentrant: boolean;
        acquireCount: number;
        ttl: number;
        acquiredAt: number;
      }
    >();
    let lockFencingCounter = 0;

    // Credential store: name -> { current value + version history }
    interface MockCredentialVersion {
      version: number;
      value: string;
      isCurrent: boolean;
      createdAtUnix: number;
      graceUntilUnix?: number;
    }
    const credentialStore = new Map<string, MockCredentialVersion[]>();
    const userStore = new Map<
      string,
      {
        id: string;
        username: string;
        email?: string;
        name?: string;
        // sdk/go/transport.User sends its tenant as tenant_id; the SDK's
        // Wails transport camel-cases it to User.tenantId.
        tenant_id: string;
        lifecycle: string;
        createdAt: string;
        updatedAt: string;
        roleIds?: string[];
        // SDK CertBinding shape, as the server lists it on the User record.
        certBindings?: { thumbprint: string; kind: string; notAfter?: string }[];
      }
    >();
    // ABAC policy documents keyed "<tenant>/<name>", stored verbatim as the
    // SDK sends them (no key-case conversion), like the server's store.
    type MockABACPolicy = {
      apiVersion: string;
      kind: string;
      metadata: {
        name: string;
        tenant?: string;
        created?: string;
        updated?: string;
        [k: string]: unknown;
      };
      spec: { enabled?: boolean; rules?: unknown[]; [k: string]: unknown };
    };
    const abacPolicyStore = new Map<string, MockABACPolicy>();
    const abacPolicyKey = (tenant: string | undefined, name: string): string =>
      `${tenant || "default"}/${name}`;

    const roleStore = new Map<
      string,
      {
        id: string;
        name: string;
        tenant: string;
        tenantId: string;
        permissions: string[];
        createdAt: string;
        updatedAt: string;
      }
    >();
    // Group store, in the Go transport group wire form (tenantID, roleIDs)
    // that cmd/qrdb/bindings_groups.go takes and returns.
    const groupStore = new Map<
      string,
      {
        id: string;
        tenantID: string;
        name: string;
        description: string;
        roleIDs: string[];
        createdAt: string;
        updatedAt: string;
      }
    >();
    // Group id -> member user ids.
    const groupMembers = new Map<string, string[]>();
    // authFactorStore holds AuthFactorBinding records (wire shape, user_id a
    // decimal string) by factor id.
    const authFactorStore = new Map<string, Record<string, unknown>>();
    let authFactorSetVersion = 0;

    // Volume pool catalog store (VolumePoolBinding). Assignments are the
    // tenants placed on each pool; tests seed them through
    // window.__volumePoolAssign because tenant placement is not a
    // VolumePoolBinding method.
    type MockVolumePool = {
      name: string;
      provider: string;
      description?: string;
      capacityBytes: number;
      reservedBytes: number;
      usedBytes: number;
      tenantCount: number;
      nodes: { ready: number; locked: number; unavailable: number; unmapped: number };
      overcommit: number;
      createdAt: string;
      updatedAt: string;
    };
    const volumePoolStore = new Map<string, MockVolumePool>();
    const volumePoolAssignments = new Map<string, { tenantId: string; reservedBytes: number }[]>();
    const volumePoolView = (p: MockVolumePool): MockVolumePool => {
      const assigned = volumePoolAssignments.get(p.name) ?? [];
      return {
        ...p,
        nodes: { ...p.nodes },
        tenantCount: assigned.length,
        reservedBytes: assigned.reduce((sum, a) => sum + a.reservedBytes, 0),
      };
    };
    (window as unknown as Record<string, unknown>).__volumePoolAssign = (
      pool: string,
      tenantId: string,
      reservedBytes: number,
    ) => {
      const list = volumePoolAssignments.get(pool) ?? [];
      list.push({ tenantId, reservedBytes });
      volumePoolAssignments.set(pool, list);
    };
    // ListTenants paginates by offset tokens. A test may hold every page
    // after the first (a request with a page token) until it releases
    // them, and read how many tenant pages were requested and answered.
    const volumePoolTenantHolds: Array<() => void> = [];
    let volumePoolHoldTenantPages = false;
    let volumePoolTenantPageCalls = 0;
    let volumePoolTenantPagesAnswered = 0;
    (window as unknown as Record<string, unknown>).__volumePoolHoldTenantPages = (on: boolean) => {
      volumePoolHoldTenantPages = on;
    };
    (window as unknown as Record<string, unknown>).__volumePoolReleaseTenantPages = () => {
      for (const release of volumePoolTenantHolds.splice(0)) release();
    };
    // The first page (empty pageToken) has its own hold, so a test can
    // assert the pool's loading state before any tenant page answers; the
    // later-page hold above stays off the first page for the pagination tests.
    const volumePoolFirstTenantPageHolds: Array<() => void> = [];
    let volumePoolHoldFirstTenantPage = false;
    (window as unknown as Record<string, unknown>).__volumePoolHoldFirstTenantPage = (
      on: boolean,
    ) => {
      volumePoolHoldFirstTenantPage = on;
    };
    (window as unknown as Record<string, unknown>).__volumePoolReleaseFirstTenantPage = () => {
      volumePoolHoldFirstTenantPage = false;
      for (const release of volumePoolFirstTenantPageHolds.splice(0)) release();
    };
    (window as unknown as Record<string, unknown>).__volumePoolTenantPageStats = () => ({
      requested: volumePoolTenantPageCalls,
      answered: volumePoolTenantPagesAnswered,
    });

    // Lease store
    let leaseStore = new Map<
      number,
      { id: number; ttl: number; granted_ttl: number; remaining_ttl: number }
    >();
    let leaseIdCounter = 0;
    // Lease each key is bound to (mvcc.putWithLease); a plain kv.put
    // releases the binding, as the server does.
    let kvLeaseBindings = new Map<string, number>();

    // One keyspace per database; "" (and "system") is the connection's
    // default database, the one every unscoped binding reaches.
    type Keyspace = {
      store: Map<string, string>;
      history: Map<string, Array<{ revision: number; value: string | null }>>;
      leases: typeof leaseStore;
      leaseBindings: Map<string, number>;
      revision: number;
      compacted: number;
    };
    const keyspaces = new Map<string, Keyspace>();
    let currentDatabase = "";
    keyspaces.set("", {
      store: kvStore,
      history: revisionHistory,
      leases: leaseStore,
      leaseBindings: kvLeaseBindings,
      revision: mvccRevision,
      compacted: compactedRevision,
    });

    /** Points the keyspace variables at database's store, creating it empty on first use. */
    function useDatabase(database: string | undefined): void {
      const name = !database || database === "system" ? "" : database;
      if (name === currentDatabase) return;
      const current = keyspaces.get(currentDatabase) as Keyspace;
      current.revision = mvccRevision;
      current.compacted = compactedRevision;
      let next = keyspaces.get(name);
      if (!next) {
        next = {
          store: new Map(),
          history: new Map(),
          leases: new Map(),
          leaseBindings: new Map(),
          revision: 0,
          compacted: 0,
        };
        keyspaces.set(name, next);
      }
      kvStore = next.store;
      revisionHistory = next.history;
      leaseStore = next.leases;
      kvLeaseBindings = next.leaseBindings;
      mvccRevision = next.revision;
      compactedRevision = next.compacted;
      currentDatabase = name;
    }

    // Collection and document stores
    const collectionStore = new Map<
      string,
      {
        name: string;
        database: string;
        id_strategy: string;
        field_hash?: string;
        schema?: Record<string, string>;
        document_count: number;
        created_at: string;
      }
    >();
    const documentStore = new Map<string, Map<string, Record<string, unknown>>>();
    for (const seed of getState().seedCollections ?? []) {
      const key = `${seed.database}/${seed.name}`;
      const docs = new Map(Object.entries(seed.documents).map(([id, doc]) => [id, { ...doc }]));
      collectionStore.set(key, {
        name: seed.name,
        database: seed.database,
        id_strategy: "unix_nano",
        document_count: docs.size,
        created_at: new Date(0).toISOString(),
      });
      documentStore.set(key, docs);
    }
    // Use BigInt for document ID generation to avoid JavaScript precision loss
    // on unix_nano-style IDs (which exceed Number.MAX_SAFE_INTEGER).
    let nextDocId = BigInt("1773108930009562724");

    // Counter-based UUID generator (deterministic for tests)
    let uuidCounter = 0;
    function fakeUUID(): string {
      uuidCounter++;
      const hex = uuidCounter.toString(16).padStart(12, "0");
      return `00000000-0000-4000-8000-${hex}`;
    }

    // The server keys users by a uint64 and sends the ID as a decimal string
    // (pkg/api/rest handlers parse it with strconv.ParseUint), so the mock
    // mints decimal IDs for users, not UUIDs.
    let userIdCounter = 0;
    function nextUserId(): string {
      userIdCounter++;
      return String(userIdCounter);
    }

    // Watch ID counter for multiple concurrent watches
    let nextWatchId = 0;

    /** Map numeric op types to string labels for BatchBinding. */
    const OP_TYPE_MAP: Record<number, string> = {
      0: "PUT",
      1: "GET",
      2: "DELETE",
      3: "RANGE",
    };

    // The store revision of the last batch that wrote, as the server keeps
    // it: a batch with a PUT or DELETE commits at the next revision, a
    // read-only batch answers 0 (pkg/service BatchService.Execute). It
    // starts at 100 so a test can tell it apart from a count of ops.
    let batchRevision = 100;

    // Mock Wails runtime for event bus (used by WatchClient)
    w.runtime = {
      EventsOnMultiple: (_eventName: string, _callback: unknown, _maxCallbacks: number) => {
        // Return unsubscribe function
        return () => {};
      },
      EventsEmit: () => {},
      EventsOff: () => {},
    };

    // Create the Wails binding namespace
    w.go = {
      main: {
        ConnectionBinding: {
          IsConnected: async () => true,
          Disconnect: async () => {},
          GetVersion: async () => ({
            version: "0.1.0-test",
            gitCommit: "abc123",
            buildDate: "2026-01-01",
          }),
        },
        WizardBinding: {
          IsFirstRun: async () => {
            maybeReject("WizardBinding.IsFirstRun");
            return getState().isFirstRun;
          },
          SaveState: async (state: unknown) => {
            maybeReject("WizardBinding.SaveState");
            const s = getState();
            s.wizardState = state as Record<string, unknown>;
            s.isFirstRun = false;
          },
          LoadState: async () => {
            maybeReject("WizardBinding.LoadState");
            return getState().wizardState;
          },
          GetConfigDir: async () => {
            maybeReject("WizardBinding.GetConfigDir");
            return getState().configDir;
          },
        },
        SealBinding: {
          // SealBinding.EnableEncryption(req) returns cmd/qrdb's
          // EnableEncryptionResult: the migration starts and the scope is
          // the tenant's when req.tenant_id is set, else the system's.
          EnableEncryption: async (req: { tenant_id?: string; strategy?: string }) => {
            maybeReject("SealBinding.EnableEncryption");
            return { status: "migration_started", scope: req?.tenant_id ? "tenant" : "system" };
          },
          // SealBinding.Unseal(secret): credential barriers only. A Shamir
          // barrier opens through a holder quorum, and the real binding
          // refuses this call for it.
          Unseal: async (_secret: string) => {
            maybeReject("SealBinding.Unseal");
            const s = getState();
            if (s.sealStatus.strategy === "shamir") {
              throw new Error(
                "qrdb/seal: a Shamir barrier unseals through a quorum of its share holders",
              );
            }
            s.sealStatus.sealed = false;
            s.unsealProgress.sealed = false;
            return { sealed: false, sharesProvided: 0, sharesRequired: 0 };
          },
          // SealBinding.ChangePassphrase(current, next, soPin): a Shamir
          // barrier has no passphrase, and the real binding refuses it.
          ChangePassphrase: async (_current: string, _next: string, _soPin: string) => {
            maybeReject("SealBinding.ChangePassphrase");
            if (getState().sealStatus.strategy === "shamir") {
              throw new Error("qrdb/seal: a Shamir barrier has no passphrase to change");
            }
          },
          // SealBinding.Seal(soPin): the PIN is recorded so a test can
          // assert what the Seal Manager sent.
          Seal: async (soPin: string) => {
            maybeReject("SealBinding.Seal");
            const s = getState();
            s.sealSoPins = [...(s.sealSoPins ?? []), soPin];
            s.sealStatus.sealed = true;
          },
          Initialize: async (_secret: string) => {
            maybeReject("SealBinding.Initialize");
            const s = getState();
            s.sealStatus.initialized = true;
            s.sealStatus.sealed = false;
            s.configInitialized = true;
          },
          // SealBinding.InitializeShamir(threshold, totalShares, policy):
          // the unseal key is split to exactly the enrolled unseal holders,
          // so the real server refuses a share count that differs from them.
          // The response is share-free.
          InitializeShamir: async (threshold: number, totalShares: number, _policy: string) => {
            maybeReject("SealBinding.InitializeShamir");
            const s = getState();
            if (s.officers.length !== totalShares) {
              throw new Error(
                `qrdb/seal: ${totalShares} shares were requested but ${s.officers.length} holders are enrolled`,
              );
            }
            s.sealStatus.initialized = true;
            s.sealStatus.sealed = false;
            s.sealStatus.sharesRequired = threshold;
            s.sealStatus.sharesTotal = totalShares;
            s.sealStatus.strategy = "shamir";
            s.configInitialized = true;
            s.officers = s.officers.map((o, i) => ({
              ...o,
              share_index: i + 1,
              share_pending: true,
            }));
            return { rootToken: "", threshold, shareCount: totalShares };
          },
          Status: async () => {
            maybeReject("SealBinding.Status");
            const st = getState().sealStatus;
            if (st.clusterHeld) {
              // A held node refuses status with 503 SEALED; the binding
              // answers with the held flag and nothing of the barrier.
              return {
                sealed: true,
                initialized: true,
                strategy: "",
                sharesRequired: 0,
                sharesProvided: 0,
                sharesTotal: 0,
                clusterSeal: null,
                clusterMigration: null,
                clusterHeld: true,
              };
            }
            return { ...st };
          },
          // SealBinding.GenerateRecoveryKeys(threshold, policy, soPin): seals
          // one envelope to each enrolled recovery holder; share-free result.
          GenerateRecoveryKeys: async (threshold: number, _policy: string, _soPin: string) => {
            maybeReject("SealBinding.GenerateRecoveryKeys");
            const s = getState();
            if (s.recoveryKeys) {
              throw new Error(
                "qrdb/seal: recovery keys already exist; rekey the recovery domain to replace them",
              );
            }
            // The split goes to every enrolled recovery holder, as the real
            // service distributes it; fewer holders than M is refused.
            const holders = (s.recoveryOfficers ?? []).length;
            if (threshold < 2) {
              throw new Error("qrdb/seal: invalid Shamir threshold");
            }
            if (holders < threshold) {
              throw new Error(
                `qrdb/seal: ${holders} recovery holders enrolled, threshold ${threshold} needs at least that many`,
              );
            }
            s.recoveryKeys = true;
            return { threshold, total: holders, share_count: holders };
          },
          RecoveryStatus: async () => {
            maybeReject("SealBinding.RecoveryStatus");
            return { has_keys: getState().recoveryKeys === true };
          },
          DeleteRecoveryKeys: async () => {
            maybeReject("SealBinding.DeleteRecoveryKeys");
            getState().recoveryKeys = false;
          },
          // SealBinding.ClusterUnseal(): clears the replicated cluster seal
          // record, written through this node by the caller, and returns it.
          ClusterUnseal: async () => {
            maybeReject("SealBinding.ClusterUnseal");
            const s = getState();
            const prev = s.sealStatus.clusterSeal;
            const next = {
              active: true,
              sealed: false,
              epoch: (prev?.epoch ?? 0) + 1,
              principal: "admin",
              principalTenant: "system",
              node: "127.0.0.1:7000",
              at: "2026-11-12T10:00:00Z",
              local: "serving",
            };
            s.sealStatus.clusterSeal = next;
            // A held node's own barrier was unsealed all along; once the
            // record clears it serves, and answers status again.
            if (s.sealStatus.clusterHeld) {
              s.sealStatus.clusterHeld = false;
              s.sealStatus.sealed = false;
            }
            return { ...next };
          },
        },
        CeremonyBinding: {
          // CeremonyBinding.Initialize(req): `qrdb init`'s desktop
          // counterpart, and the ONLY way to bring up a ceremony-backed
          // system barrier -- BarrierInitialize/BarrierInitializeShamir
          // both refuse it. Every officer and the admin credential travel
          // together in one call; there is no per-holder registration
          // call before it. The response mirrors the Go binding's
          // CeremonyInitializeResult, not the raw SDK response: the
          // admin-generate path never returns an admin key here, only
          // adminKeyPath -- the Go binding saves the key to a local file
          // and never hands the page the raw key.
          Initialize: async (req: {
            threshold?: number;
            officers?: { username: string; role?: string; csr_pem: string }[];
            secret?: string;
            admin_csr_pem?: string;
            admin_cert_pem?: string;
            admin_generate?: boolean;
          }) => {
            maybeReject("CeremonyBinding.Initialize");
            const s = getState();
            const officers = req.officers ?? [];
            const isMofN = (req.threshold ?? 0) >= 2;
            if (isMofN && officers.length === 0) {
              throw new Error("ceremony: at least one officer is required for M-of-N");
            }
            const adminPathsSelected = [
              req.admin_csr_pem,
              req.admin_cert_pem,
              req.admin_generate ? "generate" : undefined,
            ].filter((v) => v !== undefined && v !== "").length;
            if (adminPathsSelected !== 1) {
              throw new Error(
                "ceremony: exactly one admin credential path (CSR, certificate or generate) is required",
              );
            }

            s.sealStatus.initialized = true;
            s.sealStatus.sealed = false;
            s.configInitialized = true;
            if (isMofN) {
              s.sealStatus.strategy = "shamir";
              s.sealStatus.sharesRequired = req.threshold ?? 0;
              s.sealStatus.sharesTotal = officers.length;
              s.officers = officers.map((o, i) => ({
                username: o.username,
                role: o.role === "custodian" ? "custodian" : "so",
                cert_thumbprint: `mock${o.username}`,
                share_index: i + 1,
                designated: "mtls",
                factors: ["mtls"],
                encryption_kem: "",
                enrolled_at: new Date().toISOString(),
                claimed_at: "0001-01-01T00:00:00Z",
                share_pending: true,
              }));
            } else {
              s.sealStatus.strategy = req.secret ? "passphrase" : "none";
            }

            const holders = officers.map((o) => ({
              username: o.username,
              role: o.role === "custodian" ? "custodian" : "so",
              certPem: `-----BEGIN CERTIFICATE-----\nmock-holder-cert-for-${o.username}\n-----END CERTIFICATE-----`,
            }));
            const adminGenerate = req.admin_generate === true;
            return {
              spkiPin: "mockpin",
              caCertPem: "-----BEGIN CERTIFICATE-----\nca\n-----END CERTIFICATE-----",
              tlsCertPem: "-----BEGIN CERTIFICATE-----\ntls\n-----END CERTIFICATE-----",
              state: holders.length > 0 ? "enrolling" : "operational",
              shareCount: holders.length,
              holders,
              adminCertPem: "-----BEGIN CERTIFICATE-----\nadmin\n-----END CERTIFICATE-----",
              ...(adminGenerate
                ? { adminKeyPath: "/mock/config/dir/qrdb/admin-key-mock.pem" }
                : {}),
              adminCredentialSource: adminGenerate
                ? "generated"
                : req.admin_csr_pem
                  ? "csr"
                  : "byoc",
            };
          },
          Status: async () => {
            maybeReject("CeremonyBinding.Status");
            const override = getState().ceremonyStatus;
            if (override) return { ...override };
            return {
              state: getState().configInitialized ? "operational" : "awaiting_init",
              spkiPin: "mockpin",
            };
          },
          SignCSR: async (req: {
            username: string;
            so_pin: string;
            csr_pem: string;
            role: string;
          }) => {
            maybeReject("CeremonyBinding.SignCSR");
            return {
              certPem: `-----BEGIN CERTIFICATE-----\nmock-signed-${req.username}\n-----END CERTIFICATE-----`,
            };
          },
        },
        OfficerBinding: (() => {
          // Mirrors the Go OfficerBinding: RegisterHolder, ListHolders,
          // ClaimEnvelope, SubmitShare, StartRekey and RevokeHolder, each over
          // a HolderScope ({tenant_id}, {database} or {domain}), and
          // InitializeDatabaseShamir. Arguments arrive snake_case, as the SDK
          // sends them; results are the snake_case transport structs the
          // real binding returns.
          type Scope = { tenant_id?: string; database?: string; domain?: string };
          // A database scope names a Shamir database, as the database
          // service's holder custody requires.
          const shamirDatabase = (name: string): Record<string, unknown> => {
            const db = getState().databases.find((d: { name: string }) => d.name === name) as
              (Record<string, unknown> & { barrier?: { mode?: string } }) | undefined;
            if (!db || db.barrier?.mode !== "shamir") {
              throw new Error(`database: database "${name}" has no shamir barrier`);
            }
            return db;
          };
          const holdersOf = (scope: Scope): MockOfficerStatus[] => {
            const s = getState();
            if (scope.tenant_id && scope.database) {
              throw new Error("invalid scope: names both a tenant and a database");
            }
            if (scope.database) {
              shamirDatabase(scope.database);
              s.databaseOfficers = s.databaseOfficers ?? {};
              s.databaseOfficers[scope.database] = s.databaseOfficers[scope.database] ?? [];
              return s.databaseOfficers[scope.database]!;
            }
            if (scope.tenant_id) {
              s.tenantOfficers = s.tenantOfficers ?? {};
              s.tenantOfficers[scope.tenant_id] = s.tenantOfficers[scope.tenant_id] ?? [];
              return s.tenantOfficers[scope.tenant_id]!;
            }
            if (scope.domain === "recovery") {
              s.recoveryOfficers = s.recoveryOfficers ?? [];
              return s.recoveryOfficers;
            }
            return s.officers;
          };
          const round = (scope: Scope, threshold: number, policy: string, remove: string[]) => ({
            domain: scope.tenant_id || scope.database ? "unseal" : (scope.domain ?? "unseal"),
            op: "rekey",
            required: getState().sealStatus.sharesRequired || 2,
            submitted: 0,
            expires_at: new Date(Date.now() + 10 * 60 * 1000).toISOString(),
            ...(threshold > 0 ? { new_threshold: threshold } : {}),
            ...(policy ? { policy } : {}),
            ...(remove.length > 0 ? { remove } : {}),
          });
          return {
            RegisterHolder: async (
              scope: Scope,
              req: {
                username: string;
                role?: string;
                csr_pem: string;
                factors?: { name: string }[];
                designated?: string;
              },
            ) => {
              maybeReject("OfficerBinding.RegisterHolder");
              if (!req.username || !req.csr_pem)
                throw new Error("ceremony: username and CSR are required");
              const holders = holdersOf(scope);
              if (holders.some((h) => h.username === req.username)) {
                throw new Error(`ceremony: holder "${req.username}" already enrolled`);
              }
              // Mirrors holderScope.refuseOverCapacity: before initialization
              // a database barrier takes exactly N holders and no more.
              if (scope.database) {
                const db = shamirDatabase(scope.database) as Record<string, unknown> & {
                  barrier: { sharesTotal: number };
                };
                const initialized =
                  getState().databaseBarrierInitializedAt?.[scope.database] !== undefined;
                if (!initialized && holders.length >= db.barrier.sharesTotal) {
                  throw new Error(
                    `ceremony: all ${db.barrier.sharesTotal} share holders the barrier is split to are enrolled; no more can be enrolled before it is initialized`,
                  );
                }
              }
              const role = req.role === "custodian" ? "custodian" : "so";
              const factors = ["mtls", ...(req.factors ?? []).map((f) => f.name)];
              holders.push({
                username: req.username,
                role,
                cert_thumbprint: `mock${req.username}`,
                share_index: 0,
                designated: req.designated ?? "mtls",
                factors,
                encryption_kem: "dhkem-p256",
                enrolled_at: new Date().toISOString(),
                // In-page code: module constants are not in scope here.
                claimed_at: "0001-01-01T00:00:00Z",
                share_pending: false,
              });
              return {
                cert_pem: `-----BEGIN CERTIFICATE-----\nmock-holder-cert-for-${req.username}\n-----END CERTIFICATE-----`,
                role,
                designated: req.designated ?? "mtls",
                encryption_kem: "dhkem-p256",
                factors,
              };
            },
            ListHolders: async (scope: Scope) => {
              maybeReject("OfficerBinding.ListHolders");
              return holdersOf(scope).map((h) => ({ ...h }));
            },
            ClaimEnvelope: async (_req: Scope & { username: string; key_pem: string }) => {
              maybeReject("OfficerBinding.ClaimEnvelope");
              return { share_index: 1, envelope: "bW9jay1lbnZlbG9wZQ==" };
            },
            SubmitShare: async (req: Scope & { op: string; username: string }) => {
              maybeReject("OfficerBinding.SubmitShare");
              return {
                domain: req.domain ?? "unseal",
                op: req.op,
                required: 2,
                submitted: 1,
                complete: false,
              };
            },
            StartRekey: async (
              req: Scope & { threshold: number; policy?: string; so_pin?: string },
            ) => {
              maybeReject("OfficerBinding.StartRekey");
              return round(req, req.threshold, req.policy ?? "", []);
            },
            RevokeHolder: async (
              req: Scope & { username: string; threshold: number; so_pin?: string },
            ) => {
              maybeReject("OfficerBinding.RevokeHolder");
              if (!holdersOf(req).some((h) => h.username === req.username)) {
                throw new Error(`ceremony: holder "${req.username}" not found`);
              }
              return round(req, req.threshold, "", [req.username]);
            },
            // Mirrors DatabaseService.DatabaseBarrierOfficerUnenrol: a holder
            // is removed before initialization only; after it, by revocation.
            UnenrolDatabaseHolder: async (database: string, username: string) => {
              maybeReject("OfficerBinding.UnenrolDatabaseHolder");
              if (!username) throw new Error("ceremony: username is required");
              const holders = holdersOf({ database });
              if (getState().databaseBarrierInitializedAt?.[database] !== undefined) {
                throw new Error(
                  "ceremony: a holder of an initialized barrier is removed by revocation, not unenrolment",
                );
              }
              const i = holders.findIndex((h) => h.username === username);
              if (i < 0) throw new Error("ceremony: officer not found");
              holders.splice(i, 1);
            },
            // Mirrors DatabaseService.DatabaseBarrierShamirInitialize: a
            // barrier is initialized once (seal.ErrAlreadyInitialized), with
            // exactly sharesTotal holders enrolled (seal.HolderCountMismatchError);
            // the split is the M-of-N the database was created with, and the
            // barrier is left unsealed.
            InitializeDatabaseShamir: async (database: string, _policy: string) => {
              maybeReject("OfficerBinding.InitializeDatabaseShamir");
              const db = shamirDatabase(database) as Record<string, unknown> & {
                barrier: { sharesRequired: number; sharesTotal: number };
              };
              const s = getState();
              if (s.databaseBarrierInitializedAt?.[database] !== undefined) {
                throw new Error("qrdb/seal: barrier already initialized");
              }
              const holders = holdersOf({ database });
              if (holders.length !== db.barrier.sharesTotal) {
                throw new Error(
                  `qrdb/seal: ${db.barrier.sharesTotal} shares were requested but ${holders.length} holders are enrolled`,
                );
              }
              s.databaseBarrierInitializedAt = {
                ...(s.databaseBarrierInitializedAt ?? {}),
                [database]: new Date().toISOString(),
              };
              holders.forEach((h, i) => {
                h.share_index = i + 1;
                h.share_pending = true;
              });
              db.status = "open";
              return {
                threshold: db.barrier.sharesRequired,
                total_shares: db.barrier.sharesTotal,
                share_count: holders.length,
              };
            },
          };
        })(),
        EmbeddedServerBinding: {
          StartEmbedded: async (config: unknown) => {
            maybeReject("EmbeddedServerBinding.StartEmbedded");
            const s = getState();
            s.embeddedRunning = true;
            // The Go binding persists the config it started with.
            const saved = s as {
              embeddedSavedConfig?: boolean;
              embeddedSavedConfigValue?: unknown;
            };
            saved.embeddedSavedConfig = true;
            saved.embeddedSavedConfigValue = config;
          },
          StopEmbedded: async () => {
            maybeReject("EmbeddedServerBinding.StopEmbedded");
            const s = getState();
            s.embeddedRunning = false;
          },
          IsEmbedded: () => getState().embeddedRunning,
          HasSavedConfig: async () => {
            maybeReject("EmbeddedServerBinding.HasSavedConfig");
            return (getState() as { embeddedSavedConfig?: boolean }).embeddedSavedConfig === true;
          },
          RestoreEmbedded: async () => {
            maybeReject("EmbeddedServerBinding.RestoreEmbedded");
            const s = getState();
            if ((s as { embeddedSavedConfig?: boolean }).embeddedSavedConfig !== true) {
              throw new Error("no saved embedded server config");
            }
            s.embeddedRunning = true;
          },
          SavedConfig: async () => {
            maybeReject("EmbeddedServerBinding.SavedConfig");
            const s = getState() as {
              embeddedSavedConfig?: boolean;
              embeddedSavedConfigValue?: unknown;
            };
            if (s.embeddedSavedConfig !== true) {
              throw new Error("no saved embedded server config");
            }
            // A state seeded with only the flag saved a default config.
            return (
              s.embeddedSavedConfigValue ?? {
                storageBackend: "memory",
                dataDir: "/mock/saved",
                raftEnabled: false,
              }
            );
          },
          ClearSavedConfig: async () => {
            maybeReject("EmbeddedServerBinding.ClearSavedConfig");
            (getState() as { embeddedSavedConfig?: boolean }).embeddedSavedConfig = false;
          },
        },
        // Every KVBinding method takes the database it is scoped to first,
        // as the Go binding does.
        KVBinding: {
          Put: async (database: string, key: string, value: string) => {
            useDatabase(database);
            maybeReject("KVBinding.Put");
            kvStore.set(key, value);
            kvLeaseBindings.delete(key);
            recordRevision(key, value);
          },
          Get: async (database: string, key: string) => {
            // A held Get still reads the database it was sent to.
            await maybeHold("KVBinding.Get");
            useDatabase(database);
            maybeReject("KVBinding.Get");
            const val = kvStore.get(key);
            if (val === undefined) {
              throw new Error(`key "${key}" not found`);
            }
            return val;
          },
          // #1880: the mock has one replica, so every level and mode reads
          // and writes the same store; an unknown one is refused as Go does.
          PutWithMode: async (database: string, key: string, value: string, mode: string) => {
            useDatabase(database);
            maybeReject("KVBinding.PutWithMode");
            if (!["sync", "wal_durable", "batched"].includes(mode)) {
              throw new Error(`unknown write mode "${mode}"`);
            }
            kvStore.set(key, value);
            kvLeaseBindings.delete(key);
            recordRevision(key, value);
          },
          GetWithConsistency: async (database: string, key: string, level: string) => {
            useDatabase(database);
            maybeReject("KVBinding.GetWithConsistency");
            if (!["strong", "linearizable", "eventual"].includes(level)) {
              throw new Error(`unknown consistency level "${level}"`);
            }
            const val = kvStore.get(key);
            if (val === undefined) {
              throw new Error(`key "${key}" not found`);
            }
            return val;
          },
          PutIfAbsent: async (database: string, key: string, value: string) => {
            useDatabase(database);
            maybeReject("KVBinding.PutIfAbsent");
            if (kvStore.has(key)) return false;
            kvStore.set(key, value);
            recordRevision(key, value);
            return true;
          },
          CompareAndSwap: async (database: string, key: string, expected: string, next: string) => {
            useDatabase(database);
            maybeReject("KVBinding.CompareAndSwap");
            if (!kvStore.has(key) || kvStore.get(key) !== expected) return false;
            kvStore.set(key, next);
            recordRevision(key, next);
            return true;
          },
          Delete: async (database: string, key: string) => {
            // Held per database ("KVBinding.Delete@<database>"); a held
            // Delete still deletes in the database it was sent to.
            await maybeHold(`KVBinding.Delete@${database}`);
            useDatabase(database);
            maybeReject("KVBinding.Delete");
            kvStore.delete(key);
            recordRevision(key, null);
          },
          List: async (database: string, prefix: string) => {
            // Held per database ("KVBinding.List@<database>"), so a test can
            // delay one database's listing while another's completes.
            await maybeHold(`KVBinding.List@${database}`);
            useDatabase(database);
            maybeReject("KVBinding.List");
            const keys: string[] = [];
            for (const k of kvStore.keys()) {
              if (!prefix || k.startsWith(prefix)) {
                keys.push(k);
              }
            }
            return keys;
          },
          // Exists runs the same Get the Go binding does: only a missing key
          // answers false, and any other Get failure is the call's error.
          Exists: async (database: string, key: string) => {
            useDatabase(database);
            maybeReject("KVBinding.Exists");
            maybeReject("KVBinding.Get");
            return kvStore.has(key);
          },
          Scan: async (database: string, prefix: string) => {
            useDatabase(database);
            maybeReject("KVBinding.Scan");
            // Return a Record<string, string> mapping key → value, as expected by
            // the AuditLog component's `client.kv.scan()` call.
            const result: Record<string, string> = {};
            for (const [k, v] of kvStore.entries()) {
              if (!prefix || k.startsWith(prefix)) {
                result[k] = v;
              }
            }
            return result;
          },
        },
        // InvitationBinding mirrors cmd/qrdb/bindings_invitations.go and
        // pkg/service/invitation.go. Invite with a new username creates a
        // pending account (in the UserBinding state) and issues its token; a
        // bare username naming a pending account with no cert bindings
        // re-invites it (created: false) and supersedes every earlier token;
        // any other existing account is refused. Redeem (unauthenticated,
        // dials its own server) exchanges an issued token plus a CSR for a
        // certificate, consumes the token and activates the account, so an
        // unknown, superseded or reused token rejects.
        InvitationBinding: (() => {
          const issued = new Map<
            string,
            { userID: string; username: string; tenantID: string; keyPinFingerprint?: string }
          >();
          let seq = 0;
          return {
            Invite: async (req: {
              username: string;
              email?: string;
              name?: string;
              roleIDs?: string[];
              keyPinFingerprint?: string;
            }) => {
              maybeReject("InvitationBinding.Invite");
              if (!req || !req.username) throw new Error("username is required");
              // pkg/service/invitation.go keyPin: a pin, when sent, is the
              // base64url SHA-256 of the key's SubjectPublicKeyInfo (32 bytes,
              // 43 characters unpadded); a re-invite mints with the pin sent,
              // never the earlier one.
              const pin = (req.keyPinFingerprint ?? "").trim();
              if (pin !== "" && !/^[A-Za-z0-9_-]{43}$/.test(pin)) {
                throw new Error(
                  "service: invitation request field key_pin_fingerprint must be the base64url SHA-256 of the key's SubjectPublicKeyInfo",
                );
              }
              const tenantID = "default";
              const existing = Array.from(userStore.values()).find(
                (u) => u.username === req.username && u.tenant_id === tenantID,
              );
              if (existing) {
                if (req.email || req.name || (req.roleIDs ?? []).length > 0) {
                  throw new Error(
                    "invalid username: names an existing account; re-inviting it takes no email, name or roles",
                  );
                }
                if (existing.lifecycle !== "pending" || (existing.certBindings ?? []).length > 0) {
                  throw new Error(
                    `service: account ${existing.username} is not awaiting its first credential`,
                  );
                }
                for (const [t, inv] of issued) {
                  if (inv.userID === existing.id) issued.delete(t);
                }
              }
              seq += 1;
              const token = `inv-token-${seq}-${req.username}`;
              let userID: string;
              if (existing) {
                userID = existing.id;
              } else {
                userID = `user-inv-${seq}`;
                const now = new Date().toISOString();
                userStore.set(userID, {
                  id: userID,
                  username: req.username,
                  ...(req.email ? { email: req.email } : {}),
                  ...(req.name ? { name: req.name } : {}),
                  tenant_id: tenantID,
                  lifecycle: "pending",
                  createdAt: now,
                  updatedAt: now,
                  ...(req.roleIDs && req.roleIDs.length > 0 ? { roleIds: [...req.roleIDs] } : {}),
                });
              }
              issued.set(token, {
                userID,
                username: req.username,
                tenantID,
                ...(pin !== "" ? { keyPinFingerprint: pin } : {}),
              });
              return {
                id: `invitation-${seq}`,
                token,
                userID,
                username: req.username,
                tenantID,
                ...(pin !== "" ? { keyPinFingerprint: pin } : {}),
                created: !existing,
                expiresAt: new Date(Date.now() + 24 * 3600 * 1000).toISOString(),
              };
            },
            Redeem: async (req: {
              server?: string;
              transport?: string;
              caFile?: string;
              tenantID: string;
              token: string;
              csrPEM: string;
            }) => {
              maybeReject("InvitationBinding.Redeem");
              const inv = issued.get(req.token);
              if (!inv) throw new Error("invitation token is invalid or expired");
              if (!req.csrPEM || !req.csrPEM.includes("CERTIFICATE REQUEST")) {
                throw new Error("csrPEM must be a PEM certificate request");
              }
              issued.delete(req.token);
              // Redemption activates the account with its first binding.
              const account = userStore.get(inv.userID);
              if (account) {
                account.lifecycle = "active";
                account.certBindings = [{ thumbprint: `mock-spki-${inv.userID}`, kind: "mtls" }];
                account.updatedAt = new Date().toISOString();
              }
              return {
                userID: inv.userID,
                username: inv.username,
                tenantID: req.tenantID || inv.tenantID,
                certPEM: `-----BEGIN CERTIFICATE-----\nMOCK-${inv.username}\n-----END CERTIFICATE-----\n`,
              };
            },
          };
        })(),
        AdminBinding: {
          Health: async () => {
            maybeReject("AdminBinding.Health");
            return { status: "ok" };
          },
          Status: async () => {
            maybeReject("AdminBinding.Status");
            return { node: {}, shards: [] };
          },
          Peers: async () => {
            maybeReject("AdminBinding.Peers");
            // A spec seeds peers through __QRDB_MOCK_PEERS__ (snake_case, as
            // the Go binding returns them); without it the node has none.
            return (
              (window as unknown as Record<string, unknown>).__QRDB_MOCK_PEERS__ ?? { shards: [] }
            );
          },
          PromoteMember: async () => {
            maybeReject("AdminBinding.PromoteMember");
          },
          AddObserver: async () => {
            maybeReject("AdminBinding.AddObserver");
          },
          TransferLeadership: async () => {
            maybeReject("AdminBinding.TransferLeadership");
          },
          StartShard: async (req: unknown) => {
            maybeReject("AdminBinding.StartShard");
            // Tests read the request the page sent (its join anchors).
            (window as unknown as Record<string, unknown>).__lastStartShard = req;
          },
          StopShard: async () => {
            maybeReject("AdminBinding.StopShard");
          },
          Metrics: async () => {
            maybeReject("AdminBinding.Metrics");
            // The Prometheus text exposition the embedded server's
            // registries answer: a counter, a histogram and a gauge.
            return [
              "# HELP qrdb_raft_proposals_total Raft proposals.",
              "# TYPE qrdb_raft_proposals_total counter",
              'qrdb_raft_proposals_total{shard="1"} 12',
              'qrdb_raft_proposals_total{shard="2"} 7',
              "# HELP qrdb_request_seconds Request latency.",
              "# TYPE qrdb_request_seconds histogram",
              'qrdb_request_seconds_bucket{le="0.1"} 5',
              'qrdb_request_seconds_bucket{le="+Inf"} 7',
              "qrdb_request_seconds_sum 0.25",
              "qrdb_request_seconds_count 7",
              "# HELP go_goroutines Number of goroutines that currently exist.",
              "# TYPE go_goroutines gauge",
              "go_goroutines 42",
              "",
            ].join("\n");
          },
          StateHashes: async () => {
            maybeReject("AdminBinding.StateHashes");
            // A spec seeds hashes through __QRDB_MOCK_STATE_HASHES__ (snake_case,
            // as the Go binding returns them); without it the node reports its
            // replica of the mock topology's shard 1.
            return (
              (window as unknown as Record<string, unknown>).__QRDB_MOCK_STATE_HASHES__ ?? {
                node_id: "node-1",
                replicas: [
                  {
                    tenant_id: "",
                    shard_id: 1,
                    replica_id: 1,
                    applied_index: 42,
                    records: 3,
                    hash: "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
                    error: "",
                  },
                ],
              }
            );
          },
          AddMember: async () => {
            maybeReject("AdminBinding.AddMember");
          },
          RemoveMember: async () => {
            maybeReject("AdminBinding.RemoveMember");
          },
          RequestSnapshot: async () => {
            maybeReject("AdminBinding.RequestSnapshot");
          },
          Drain: async () => {
            maybeReject("AdminBinding.Drain");
          },
          Capabilities: async () => {
            maybeReject("AdminBinding.Capabilities");
            // The Go binding returns *transport.CapabilitiesResponse: one
            // boolean per feature, keyed by its JSON tag.
            const caps = getState();
            const raft = caps.serverMode === "raft";
            return {
              mode: raft ? "raft" : "standalone",
              etcd: caps.capabilitiesEtcd ?? true,
              kv: true,
              mvcc: true,
              transaction: true,
              batch: true,
              watch: true,
              lease: true,
              lock: true,
              index: true,
              cluster: raft,
              backup: true,
              rebalance: raft,
              timeSeries: false,
              vector: false,
              fts: false,
              // The stateless RAGBinding below answers, so the mocked
              // server advertises RAG; rag.spec.ts overrides it to false.
              rag: true,
            };
          },
          // NodeCompaction and SetNodeCompaction mirror AdminBinding: the Go
          // *DatabaseCompactionConfig is null when no policy is set, and a
          // null or mode-less policy turns it off.
          NodeCompaction: async () => {
            maybeReject("AdminBinding.NodeCompaction");
            return nodeCompaction;
          },
          SetNodeCompaction: async (policy: CompactionPolicy | null) => {
            maybeReject("AdminBinding.SetNodeCompaction");
            nodeCompaction = policy && policy.mode && policy.mode !== "off" ? { ...policy } : null;
            return nodeCompaction;
          },
          // JoinTokenMintable and MintJoinToken mirror AdminBinding: minting
          // is offered only when the active profile is an authenticated
          // external connection (__QRDB_MOCK_REMOTE__), never the embedded
          // one, and MintJoinToken refuses there just as the Go binding does.
          JoinTokenMintable: async () => {
            maybeReject("AdminBinding.JoinTokenMintable");
            return (window as unknown as Record<string, unknown>).__QRDB_MOCK_REMOTE__ === true;
          },
          MintJoinToken: async (nodeId: string, _ttlSeconds: number) => {
            maybeReject("AdminBinding.MintJoinToken");
            if ((window as unknown as Record<string, unknown>).__QRDB_MOCK_REMOTE__ !== true) {
              throw new Error(
                "join tokens are minted only over an authenticated remote connection",
              );
            }
            return {
              token: `mock-join-token-${nodeId}`,
              expires_at: "2030-01-01T00:00:00Z",
            };
          },
          GetTopology: async () => {
            maybeReject("AdminBinding.GetTopology");
            return {
              node_id: "node-1",
              raft_address: "127.0.0.1:63001",
              shard_count: 1,
              shards: [
                {
                  shard_id: 1,
                  replica_id: 1,
                  is_leader: true,
                  leader_id: 1,
                  nodes: { "1": "127.0.0.1:63001" },
                },
              ],
            };
          },
        },
        MVCCBinding: {
          PutWithLease: async (database: string, key: string, value: string, leaseId?: number) => {
            noteMvccDatabase("PutWithLease", database);
            useDatabase(database);
            maybeReject("MVCCBinding.PutWithLease");
            kvStore.set(key, value);
            if (leaseId) kvLeaseBindings.set(key, leaseId);
            else kvLeaseBindings.delete(key);
            const rev = recordRevision(key, value);
            return { revision: rev, leaseId: leaseId ?? 0 };
          },
          // MVCCKeyValue's key/value fields carry the same binary-safe
          // base64 wire encoding as RestoreKeyChange.key (see
          // sdk/typescript/src/transform.ts's decodeMVCCKV, which every
          // caller of GetRevision/GetAtRevision/Range unconditionally
          // base64-decodes) -- so, unlike KVBinding's plaintext strings,
          // every key/value this binding returns must be base64-encoded
          // here to round-trip correctly.
          GetRevision: async (database: string, key: string) => {
            noteMvccDatabase("GetRevision", database);
            useDatabase(database);
            maybeReject("MVCCBinding.GetRevision");
            await maybeHold("MVCCBinding.GetRevision");
            const val = kvStore.get(key);
            if (val === undefined) throw new Error(`key "${key}" not found`);
            const leaseId = kvLeaseBindings.get(key) ?? 0;
            return {
              key: encodeB64(key),
              value: encodeB64(val),
              revision: currentModRevision(key),
              version: 1,
              ...(leaseId ? { leaseId } : {}),
            };
          },
          GetAtRevision: async (database: string, key: string, revision: number) => {
            noteMvccDatabase("GetAtRevision", database);
            useDatabase(database);
            maybeReject("MVCCBinding.GetAtRevision");
            if (revision < compactedRevision) {
              throw new Error(
                `mvcc: required revision ${revision} has been compacted (compacted to ${compactedRevision})`,
              );
            }
            const val = valueAtRevision(key, revision);
            if (val === null) throw new Error(`key "${key}" not found at revision ${revision}`);
            return { key: encodeB64(key), value: encodeB64(val), revision };
          },
          // start/end select the live-key range as usual; a truthy
          // opts.revision (the ONLY field KVExplorer's as-of browse sends,
          // via client.mvcc.range(start, end, {revision})) switches to a
          // historical reconstruction from revisionHistory instead of the
          // live kvStore, so a caller can browse the keyspace exactly as it
          // looked at that revision -- including keys since deleted, and
          // excluding keys not yet created.
          Range: async (
            database: string,
            start: string,
            end: string,
            opts?: { revision?: number },
          ) => {
            noteMvccDatabase("Range", database);
            useDatabase(database);
            maybeReject("MVCCBinding.Range");
            const asOf =
              opts && typeof opts.revision === "number" && opts.revision > 0 ? opts.revision : null;
            const kvs: { key: string; value: string }[] = [];
            if (asOf !== null) {
              for (const key of revisionHistory.keys()) {
                if (key < start || (end !== "" && key >= end)) continue;
                const val = valueAtRevision(key, asOf);
                if (val !== null) kvs.push({ key, value: val });
              }
              kvs.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
            } else {
              for (const [k, v] of kvStore.entries()) {
                if (k >= start && (end === "" || k < end)) {
                  kvs.push({ key: k, value: v });
                }
              }
            }
            return {
              kvs: kvs.map((kv) => ({ key: encodeB64(kv.key), value: encodeB64(kv.value) })),
              count: kvs.length,
            };
          },
          Compact: async (database: string, revision: number) => {
            noteMvccDatabase("Compact", database);
            useDatabase(database);
            maybeReject("MVCCBinding.Compact");
            if (revision > mvccRevision) {
              throw new Error(`mvcc: required revision ${revision} is a future revision`);
            }
            if (revision > compactedRevision) compactedRevision = revision;
            (window as unknown as { __mvccCompactedRevision?: number }).__mvccCompactedRevision =
              compactedRevision;
          },
          CurrentRevision: async (database: string) => {
            noteMvccDatabase("CurrentRevision", database);
            useDatabase(database);
            await maybeHold("MVCCBinding.CurrentRevision");
            // A store without revisions answers 501, per database.
            if ((getState().noRevisionDatabases ?? []).includes(database)) {
              throw new Error("501 Not Implemented");
            }
            maybeReject("MVCCBinding.CurrentRevision");
            return mvccRevision;
          },
          // Mirrors the real MVCCBinding.RestoreToRevision (cmd/qrdb/bindings_mvcc.go):
          // req arrives snake_case (prefix/keys base64-encoded, matching the
          // SDK's wire convention for []byte fields -- see
          // sdk/typescript/src/wails.ts's restoreToRevision), and the
          // response is returned snake_case too (from_revision/to_revision/
          // value_bytes/dry_run) -- NOT pre-camelCased here -- because the
          // SDK's wrapBindings() Proxy (wails.ts) already applies
          // fromSnake()/deepSnakeToCamel() to every MVCCBinding call's
          // result before the Svelte component ever sees it, exactly as it
          // does for the real backend's Go-json-tagged response. Returning
          // already-camelCase fields here would double-transform nothing
          // (single words are unaffected) but would misrepresent the wire
          // shape this mock exists to stand in for.
          RestoreToRevision: async (
            database: string,
            req: {
              revision: number;
              prefix?: string;
              keys?: string[];
              dry_run?: boolean;
              force?: boolean;
            },
          ) => {
            noteMvccDatabase("RestoreToRevision", database);
            useDatabase(database);
            maybeReject("MVCCBinding.RestoreToRevision");
            const revision = Number(req.revision) || 0;
            const dryRun = Boolean(req.dry_run);
            const force = Boolean(req.force);
            const prefix = req.prefix !== undefined ? decodeB64(req.prefix) : undefined;
            const explicitKeys = Array.isArray(req.keys) ? req.keys.map(decodeB64) : undefined;

            // Candidate set: every key this mock has EVER recorded history
            // for (live now or deleted since), scoped by prefix or the
            // explicit key list -- mirrors the real server's use of the
            // durable revision index to find keys deleted since the target
            // revision (pkg/service/mvcc_restore.go's planRestorePrefix doc
            // comment), which is what lets a prefix restore recreate a
            // bulk-deleted key.
            let candidates: string[];
            if (explicitKeys) {
              candidates = explicitKeys;
            } else {
              candidates = [];
              for (const key of revisionHistory.keys()) {
                if (prefix === undefined || key.startsWith(prefix)) candidates.push(key);
              }
            }
            candidates = Array.from(new Set(candidates)).sort();

            type Change = {
              key: string;
              action: "revert" | "recreate" | "delete";
              from_revision: number;
              to_revision: number;
              value_bytes: number;
            };
            const changes: Change[] = [];
            let skipped = 0;
            for (const key of candidates) {
              const was = valueAtRevision(key, revision);
              const is = kvStore.has(key) ? (kvStore.get(key) as string) : null;
              if (was !== null && is !== null) {
                if (was === is) {
                  skipped++;
                  continue;
                }
                changes.push({
                  key: encodeB64(key),
                  action: "revert",
                  from_revision: currentModRevision(key),
                  to_revision: revision,
                  value_bytes: was.length,
                });
              } else if (was !== null) {
                changes.push({
                  key: encodeB64(key),
                  action: "recreate",
                  from_revision: 0,
                  to_revision: revision,
                  value_bytes: was.length,
                });
              } else if (is !== null) {
                changes.push({
                  key: encodeB64(key),
                  action: "delete",
                  from_revision: currentModRevision(key),
                  to_revision: 0,
                  value_bytes: 0,
                });
              } else {
                skipped++;
              }
            }

            if (dryRun) {
              return { revision, changes, applied: 0, skipped, conflicted: 0, dry_run: true };
            }

            // restoreSimulateConflict lets a test deterministically exercise
            // the conflict/"Retry with Force" path without a real
            // distributed race (that race is covered end-to-end by
            // test/integration/kv_restore_cli_test.go's conflict subtest):
            // when set, and Force is NOT set, the first computed change is
            // reported as a conflict (left unapplied) instead of applied.
            // A subsequent Force retry always applies everything
            // unconditionally, exactly like the real server.
            const simulateConflict = Boolean(getState().restoreSimulateConflict) && !force;
            const conflicts: Change[] = [];
            let applied = 0;
            changes.forEach((c, i) => {
              if (simulateConflict && i === 0) {
                conflicts.push(c);
                return;
              }
              const key = decodeB64(c.key);
              if (c.action === "delete") {
                kvStore.delete(key);
                recordRevision(key, null);
              } else {
                const val = valueAtRevision(key, revision) as string;
                kvStore.set(key, val);
                recordRevision(key, val);
              }
              applied++;
            });

            return {
              revision,
              changes,
              conflicts: conflicts.length > 0 ? conflicts : undefined,
              applied,
              skipped,
              conflicted: conflicts.length,
              dry_run: false,
            };
          },
        },
        TransactionBinding: {
          Execute: async () => {
            maybeReject("TransactionBinding.Execute");
            return { succeeded: true, responses: [] };
          },
        },
        BatchBinding: {
          Execute: async (
            database: string,
            ops: { type: number | string; key: string; value?: string }[],
          ) => {
            maybeReject("BatchBinding.Execute");
            useDatabase(database);
            let writes = false;
            const responses = ops.map(
              (op: { type: number | string; key: string; value?: string }) => {
                // Handle both numeric (from SDK) and string op types
                const typeStr =
                  typeof op.type === "number"
                    ? (OP_TYPE_MAP[op.type] ?? "UNKNOWN")
                    : String(op.type).toUpperCase();
                switch (typeStr) {
                  case "PUT":
                    writes = true;
                    kvStore.set(op.key, op.value ?? "");
                    return { key: op.key, value: "" };
                  case "GET": {
                    const val = kvStore.get(op.key);
                    return { key: op.key, value: val ?? "" };
                  }
                  case "DELETE":
                    writes = true;
                    kvStore.delete(op.key);
                    return { key: op.key, value: "" };
                  default:
                    return { key: op.key, value: "" };
                }
              },
            );
            if (!writes) return { responses, revision: 0 };
            batchRevision += 1;
            return { responses, revision: batchRevision };
          },
          ImportFile: async (_database: string, _filePath: string, _opts: unknown) => {
            maybeReject("BatchBinding.ImportFile");
            return { total: 3, succeeded: 3, failed: 0, errors: [] };
          },
          AvailableCodecs: async () => {
            maybeReject("BatchBinding.AvailableCodecs");
            return ["avro", "bson", "json", "msgpack", "protobuf", "yaml"];
          },
          AvailableImportFormats: async () => {
            maybeReject("BatchBinding.AvailableImportFormats");
            return ["auto", "csv", "json", "ndjson", "yaml", "archive"];
          },
        },
        WatchBinding: {
          Watch: async () => {
            maybeReject("WatchBinding.Watch");
            return ++nextWatchId;
          },
          WatchPrefix: async () => {
            maybeReject("WatchBinding.WatchPrefix");
            return ++nextWatchId;
          },
          Unwatch: async () => {
            maybeReject("WatchBinding.Unwatch");
          },
          CancelWatch: async () => {
            maybeReject("WatchBinding.Unwatch");
          },
        },
        IndexBinding: (() => {
          // Index metadata store: indexName → { fieldName, unique, sparse, numeric, entries }
          //
          // entries is the inverted index: fieldValue → docKeys[].
          // It is keyed by the stringified field value so that both numeric
          // and string fields round-trip correctly through JSON comparisons.
          const indexStore = new Map<
            string,
            {
              name: string;
              fieldName: string;
              unique: boolean;
              sparse: boolean;
              numeric: boolean;
              entries: Map<string, string[]>;
            }
          >();

          /** Stringify any scalar field value to a stable lookup key. */
          function fieldKey(value: unknown): string {
            if (value === null || value === undefined) return "";
            if (typeof value === "object") return JSON.stringify(value);
            return String(value);
          }

          /**
           * Add a single document to every index whose name starts with
           * "{database}.{collection}.".  Called by InsertDocument after the
           * document has been persisted.
           */
          function indexDocument(
            database: string,
            collection: string,
            docId: string,
            doc: Record<string, unknown>,
          ): void {
            const prefix = `${database}.${collection}.`;
            for (const [, idx] of indexStore.entries()) {
              if (!idx.name.startsWith(prefix)) continue;
              const rawValue = doc[idx.fieldName];
              // Sparse indexes skip documents that are missing the field.
              if (rawValue === undefined || rawValue === null) {
                if (idx.sparse) continue;
              }
              const fk = fieldKey(rawValue);
              if (fk === "") continue;
              let keys = idx.entries.get(fk);
              if (keys === undefined) {
                keys = [];
                idx.entries.set(fk, keys);
              }
              if (!keys.includes(docId)) keys.push(docId);
            }
          }

          return {
            // Every index binding takes the scoped database first, as the Go
            // binding does; collection indexes already carry the database in
            // their names, so the mock keeps one index store.
            Create: async (
              _database: string,
              req: {
                name: string;
                field_name: string;
                unique?: boolean;
                sparse?: boolean;
                numeric?: boolean;
              },
            ) => {
              maybeReject("IndexBinding.Create");
              const entries = new Map<string, string[]>();
              // Backfill from any documents that already exist in the collection.
              // The index name format is "{database}.{collection}.{field}".
              const parts = req.name.split(".");
              if (parts.length >= 3) {
                const database = parts[0];
                const collection = parts[1];
                const collKey = `${database}/${collection}`;
                const existingDocs = documentStore.get(collKey);
                if (existingDocs !== undefined) {
                  for (const [docId, doc] of existingDocs.entries()) {
                    const rawValue = doc[req.field_name];
                    if (rawValue === undefined || rawValue === null) {
                      if (req.sparse ?? false) continue;
                    }
                    const fk = fieldKey(rawValue);
                    if (fk === "") continue;
                    let keys = entries.get(fk);
                    if (keys === undefined) {
                      keys = [];
                      entries.set(fk, keys);
                    }
                    keys.push(docId);
                  }
                }
              }
              indexStore.set(req.name, {
                name: req.name,
                fieldName: req.field_name,
                unique: req.unique ?? false,
                sparse: req.sparse ?? false,
                numeric: req.numeric ?? false,
                entries,
              });
            },
            Drop: async (_database: string, name: string) => {
              maybeReject("IndexBinding.Drop");
              if (!indexStore.has(name)) throw new Error(`index "${name}" not found`);
              indexStore.delete(name);
            },
            Query: async (_database: string, indexName: string, value: string) => {
              maybeReject("IndexBinding.Query");
              const idx = indexStore.get(indexName);
              if (idx === undefined) return { keys: [] };
              if (idx.numeric) {
                // Numeric index: compare parsed integers so "123" matches stored key "123"
                const queryNum = Number(value);
                for (const [storedKey, keys] of idx.entries.entries()) {
                  if (Number(storedKey) === queryNum) {
                    return { keys: [...keys] };
                  }
                }
                return { keys: [] };
              }
              const keys = idx.entries.get(value) ?? [];
              return { keys: [...keys] };
            },
            Scan: async (_database: string, indexName: string, start: string, end: string) => {
              maybeReject("IndexBinding.Scan");
              const idx = indexStore.get(indexName);
              if (idx === undefined) return { entries: [] };
              const result: { value: string; keys: string[] }[] = [];
              if (idx.numeric) {
                // Numeric range scan: start <= numericValue < end
                const startNum = Number(start);
                const endNum = Number(end);
                for (const [value, keys] of idx.entries.entries()) {
                  const n = Number(value);
                  if (n >= startNum && n < endNum) {
                    result.push({ value, keys: [...keys] });
                  }
                }
                // Return in numeric order for deterministic test assertions.
                result.sort((a, b) => Number(a.value) - Number(b.value));
              } else {
                // Lexicographic range scan: start <= value < end
                for (const [value, keys] of idx.entries.entries()) {
                  if (value >= start && value < end) {
                    result.push({ value, keys: [...keys] });
                  }
                }
                result.sort((a, b) => (a.value < b.value ? -1 : a.value > b.value ? 1 : 0));
              }
              return { entries: result };
            },
            List: async (_database: string) => {
              maybeReject("IndexBinding.List");
              return { names: Array.from(indexStore.keys()) };
            },
            // Expose the internal helpers so CollectionBinding.InsertDocument
            // can call them without a second Map declaration.
            __indexDocument: indexDocument,
            __indexStore: indexStore,
          };
        })(),
        LeaseBinding: {
          Grant: async (database: string, ttl: number) => {
            useDatabase(database);
            maybeReject("LeaseBinding.Grant");
            const id = ++leaseIdCounter;
            leaseStore.set(id, { id, ttl, granted_ttl: ttl, remaining_ttl: ttl });
            return { id, ttl, granted_ttl: ttl, remaining_ttl: ttl };
          },
          Revoke: async (database: string, id: number) => {
            useDatabase(database);
            maybeReject("LeaseBinding.Revoke");
            if (!leaseStore.has(id)) throw new Error(`lease ${id} not found`);
            leaseStore.delete(id);
          },
          KeepAlive: async (database: string, id: number) => {
            useDatabase(database);
            maybeReject("LeaseBinding.KeepAlive");
            const lease = leaseStore.get(id);
            if (!lease) throw new Error(`lease ${id} not found`);
            // Reset TTL back to granted_ttl on keep-alive
            lease.ttl = lease.granted_ttl;
            lease.remaining_ttl = lease.granted_ttl;
            return { ...lease };
          },
          TimeToLive: async (database: string, id: number) => {
            useDatabase(database);
            maybeReject("LeaseBinding.TimeToLive");
            const lease = leaseStore.get(id);
            if (!lease) throw new Error(`lease ${id} not found`);
            return { ...lease };
          },
          List: async (database: string) => {
            useDatabase(database);
            maybeReject("LeaseBinding.List");
            return Array.from(leaseStore.values());
          },
        },
        TimeSeriesBinding: (() => {
          const tsPoints: Array<{
            metric: string;
            value: number;
            timestampNs: number;
            tags?: { key: string; value: string }[];
          }> = [];
          const tsRetentionStore = new Map<string, number>();
          const tsDeletedMetrics = new Set<string>();
          return {
            Write: async (_database: string, point: Record<string, unknown>) => {
              // TimeSeriesBinding.Write(point *TSDataPoint): one snake_case object.
              maybeReject("TimeSeriesBinding.Write");
              const metric = point["metric"] as string;
              const value = point["value"] as number;
              const timestampNs = (point["timestamp_ns"] ??
                point["timestampNs"] ??
                Date.now() * 1_000_000) as number;
              if (!tsDeletedMetrics.has(metric)) {
                tsPoints.push({ metric, value, timestampNs });
              }
            },
            WriteBatch: async (
              _database: string,
              points: Array<{ metric: string; value: number; timestampNs: number }>,
            ) => {
              maybeReject("TimeSeriesBinding.WriteBatch");
              for (const p of points) {
                if (!tsDeletedMetrics.has(p.metric)) {
                  tsPoints.push({ ...p });
                }
              }
            },
            WritePoint: async (_database: string, point: Record<string, unknown>) => {
              maybeReject("TimeSeriesBinding.WritePoint");
              const metric = point["metric"] as string;
              const tsNs = (point["timestamp_ns"] ?? point["timestampNs"]) as number;
              if (!tsDeletedMetrics.has(metric)) {
                tsPoints.push({
                  metric,
                  value: point["value"] as number,
                  timestampNs: tsNs,
                  tags: point["tags"] as { key: string; value: string }[] | undefined,
                });
              }
            },
            Query: async (_database: string, req: Record<string, unknown>) => {
              maybeReject("TimeSeriesBinding.Query");
              const startNs = (req["start_ns"] ?? req["startNs"]) as number;
              const endNs = (req["end_ns"] ?? req["endNs"]) as number;
              const filtered = tsPoints.filter(
                (p) =>
                  p.metric === req["metric"] && p.timestampNs >= startNs && p.timestampNs <= endNs,
              );
              return {
                points: filtered.map((p) => ({
                  metric: p.metric,
                  value: p.value,
                  timestampNs: p.timestampNs,
                  tags: p.tags ?? [],
                })),
              };
            },
            Aggregate: async (_database: string, req: Record<string, unknown>) => {
              maybeReject("TimeSeriesBinding.Aggregate");
              const startNs = (req["start_ns"] ?? req["startNs"]) as number;
              const endNs = (req["end_ns"] ?? req["endNs"]) as number;
              const filtered = tsPoints.filter(
                (p) =>
                  p.metric === req["metric"] && p.timestampNs >= startNs && p.timestampNs <= endNs,
              );
              if (filtered.length === 0) return { result: 0 };
              const values = filtered.map((p) => p.value);
              switch (req["aggregation"]) {
                case "sum":
                  return { result: values.reduce((a: number, b: number) => a + b, 0) };
                case "avg":
                  return {
                    result: values.reduce((a: number, b: number) => a + b, 0) / values.length,
                  };
                case "min":
                  return { result: Math.min(...values) };
                case "max":
                  return { result: Math.max(...values) };
                case "count":
                  return { result: values.length };
                default:
                  return { result: 0 };
              }
            },
            RichQuery: async (_database: string) => {
              maybeReject("TimeSeriesBinding.RichQuery");
              return { series: [] };
            },
            DeleteSeries: async (_database: string, req: { metric: string }) => {
              maybeReject("TimeSeriesBinding.DeleteSeries");
              let deleted = 0;
              for (let i = tsPoints.length - 1; i >= 0; i--) {
                if (tsPoints[i].metric === req.metric) {
                  tsPoints.splice(i, 1);
                  deleted++;
                }
              }
              tsRetentionStore.delete(req.metric);
              tsDeletedMetrics.add(req.metric);
              return { deleted };
            },
            GetRetention: async (_database: string, req: { metric: string }) => {
              maybeReject("TimeSeriesBinding.GetRetention");
              // As the Go binding: an unset policy is the engine's non-nil
              // empty policy (duration 0), not null.
              return { policy: { durationNs: tsRetentionStore.get(req.metric) ?? 0 } };
            },
            SetRetention: async (
              _database: string,
              req: { metric: string; policy?: { duration_ns?: number } },
            ) => {
              maybeReject("TimeSeriesBinding.SetRetention");
              tsRetentionStore.set(req.metric, req.policy?.duration_ns ?? 0);
            },
            ListMetrics: async (_database: string, req?: { prefix?: string }) => {
              maybeReject("TimeSeriesBinding.ListMetrics");
              const metricSet = new Set<string>();
              for (const p of tsPoints) {
                if (!tsDeletedMetrics.has(p.metric)) {
                  metricSet.add(p.metric);
                }
              }
              let metrics = Array.from(metricSet);
              if (req?.prefix) {
                metrics = metrics.filter((m) => m.startsWith(req.prefix!));
              }
              return { metrics };
            },
          };
        })(),
        // Stateless RAGBinding: the Go transport.RAG* response shapes.
        // rag.spec.ts installs a stateful one.
        RAGBinding: {
          IngestDocument: async (
            _database: unknown,
            req: { document_id?: string; namespace?: string },
          ) => ({
            document_id: req?.document_id ?? "",
            chunk_count: 0,
            namespace: req?.namespace ?? "",
          }),
          Query: async () => ({ results: [] }),
          ListDocuments: async () => ({ documents: [], total: 0 }),
          DeleteDocument: async (_database: unknown, req: { document_id?: string }) => ({
            document_id: req?.document_id ?? "",
            chunks_removed: 0,
          }),
        },
        VectorBinding: {
          CreateNamespace: async () => ({}),
          DeleteNamespace: async () => {},
          ListNamespaces: async () => ({ namespaces: [] }),
          GetNamespaceInfo: async () => ({}),
          UpsertVector: async () => ({}),
          GetVector: async () => ({}),
          DeleteVector: async () => {},
          // The Go BatchUpsertResponse / BatchDeleteVectorsResponse shapes.
          BatchUpsert: async (_database: unknown, req: { vectors?: unknown[] }) => ({
            ids: [],
            versions: [],
            timestamp: 0,
            success: true,
            inserted_count: (req?.vectors ?? []).length,
          }),
          BatchDeleteVectors: async (_database: unknown, req: { ids?: unknown[] }) => ({
            deleted_count: (req?.ids ?? []).length,
            failed_ids: [],
            timestamp: 0,
            success: true,
          }),
          ListVectors: async () => ({ vectors: [] }),
          UpdateMetadata: async () => {},
          SearchSimilar: async () => ({ results: [] }),
          SearchByMetadata: async () => ({ results: [] }),
          // transport.HybridSearchRequest: query_vector is required.
          HybridSearch: async (_database: unknown, req: { query_vector?: number[] }) => {
            if (!Array.isArray(req?.query_vector) || req.query_vector.length === 0) {
              throw new Error("query vector is required");
            }
            return { results: [] };
          },
          SearchByID: async () => ({ results: [] }),
          RebuildIndex: async () => ({}),
          GetRebuildProgress: async () => ({}),
          GetIndexStats: async () => ({}),
          CompactNamespace: async () => ({}),
          GetCompactionProgress: async () => ({}),
        },
        UserBinding: {
          Create: async (req: {
            username: string;
            email?: string;
            name?: string;
            tenant_id?: string;
            lifecycle?: string;
          }) => {
            maybeReject("UserBinding.Create");
            // The server creates an account only as pending, active or disabled.
            const initial = req.lifecycle || "active";
            if (!["pending", "active", "disabled"].includes(initial)) {
              throw new Error(`cannot create a user in lifecycle "${initial}"`);
            }
            const id = nextUserId();
            const now = new Date().toISOString();
            const user = {
              id,
              username: req.username,
              ...(req.email ? { email: req.email } : {}),
              ...(req.name ? { name: req.name } : {}),
              tenant_id: req.tenant_id || "default",
              lifecycle: initial,
              createdAt: now,
              updatedAt: now,
            };
            userStore.set(id, user);
            return { ...user };
          },
          Get: async (id: string) => {
            maybeReject("UserBinding.Get");
            const user = userStore.get(id);
            if (!user) throw new Error(`user "${id}" not found`);
            return { ...user, roleIds: [...(user.roleIds ?? [])] };
          },
          Update: async (req: {
            id: string;
            username?: string;
            email?: string;
            name?: string;
            tenant_id?: string;
            role_ids?: string[];
          }) => {
            // Held (holdCall "UserBinding.Update"), so a test can open
            // another sheet while a save is in flight.
            await maybeHold("UserBinding.Update");
            maybeReject("UserBinding.Update");
            const user = userStore.get(req.id);
            if (!user) throw new Error(`user "${req.id}" not found`);
            // transport.UpdateUserRequest.RoleIDs (role_ids, omitempty): a
            // non-empty set replaces the user's roles, as the server does.
            if (req.role_ids !== undefined && req.role_ids.length > 0)
              user.roleIds = [...req.role_ids];
            if (req.username !== undefined) user.username = req.username;
            if (req.email) user.email = req.email;
            if (req.name) user.name = req.name;
            if (req.tenant_id !== undefined) user.tenant_id = req.tenant_id;
            user.updatedAt = new Date().toISOString();
            return { ...user };
          },
          Delete: async (id: string) => {
            await maybeHold("UserBinding.Delete");
            maybeReject("UserBinding.Delete");
            userStore.delete(id);
          },
          List: async (req?: { tenant_id?: string; page?: number; page_size?: number }) => {
            maybeReject("UserBinding.List");
            // Lists the tenant asked for; with none, the caller's own
            // (MockState.callerTenant), as pkg/user ListUsers does.
            const tenant = req?.tenant_id || getState().callerTenant;
            // Pages like pkg/user/store.go: 100 users unless asked otherwise.
            const all = Array.from(userStore.values()).filter(
              (u) => tenant === undefined || u.tenant_id === tenant,
            );
            const size = req?.page_size !== undefined && req.page_size > 0 ? req.page_size : 100;
            const page = req?.page !== undefined && req.page > 0 ? req.page : 1;
            const users = all.slice((page - 1) * size, page * size);
            return { users, total: all.length, hasMore: page * size < all.length };
          },
          Enable: async (id: string) => {
            maybeReject("UserBinding.Enable");
            const user = userStore.get(id);
            if (user) {
              user.lifecycle = "active";
              user.updatedAt = new Date().toISOString();
            }
          },
          Disable: async (id: string) => {
            maybeReject("UserBinding.Disable");
            const user = userStore.get(id);
            if (user) {
              user.lifecycle = "disabled";
              user.updatedAt = new Date().toISOString();
            }
          },
          // Suspend and Unsuspend are narrower than Enable/Disable, as on the
          // server: only active suspends and only suspended unsuspends.
          Suspend: async (id: string) => {
            maybeReject("UserBinding.Suspend");
            const user = userStore.get(id);
            if (!user) throw new Error(`user "${id}" not found`);
            if (user.lifecycle !== "active") {
              throw new Error(`cannot suspend a user in lifecycle "${user.lifecycle}"`);
            }
            user.lifecycle = "suspended";
            user.updatedAt = new Date().toISOString();
          },
          Unsuspend: async (id: string) => {
            maybeReject("UserBinding.Unsuspend");
            const user = userStore.get(id);
            if (!user) throw new Error(`user "${id}" not found`);
            if (user.lifecycle !== "suspended") {
              throw new Error(`cannot unsuspend a user in lifecycle "${user.lifecycle}"`);
            }
            user.lifecycle = "active";
            user.updatedAt = new Date().toISOString();
          },
          // ActivatePending moves only pending to active, as on the server.
          ActivatePending: async (id: string) => {
            maybeReject("UserBinding.ActivatePending");
            const user = userStore.get(id);
            if (!user) throw new Error(`user "${id}" not found`);
            if (user.lifecycle !== "pending") {
              throw new Error(`account is not pending (lifecycle "${user.lifecycle}")`);
            }
            user.lifecycle = "active";
            user.updatedAt = new Date().toISOString();
            return { ...user, roleIds: [...(user.roleIds ?? [])] };
          },
          // GetByUsername and GetByEmail take (tenantID, value); an empty
          // tenant means the default tenant, as on the server.
          GetByUsername: async (tenantID: string, username: string) => {
            maybeReject("UserBinding.GetByUsername");
            const tenant = tenantID || "default";
            for (const user of userStore.values()) {
              if (user.username === username && user.tenant_id === tenant) {
                return { ...user, roleIds: [...(user.roleIds ?? [])] };
              }
            }
            throw new Error(`user "${username}" not found`);
          },
          GetByEmail: async (tenantID: string, email: string) => {
            maybeReject("UserBinding.GetByEmail");
            const tenant = tenantID || "default";
            for (const user of userStore.values()) {
              if (user.email === email && user.tenant_id === tenant) {
                return { ...user, roleIds: [...(user.roleIds ?? [])] };
              }
            }
            throw new Error(`user with email "${email}" not found`);
          },
          GetByCertThumbprint: async (thumbprint: string) => {
            maybeReject("UserBinding.GetByCertThumbprint");
            for (const user of userStore.values()) {
              if ((user.certBindings ?? []).some((b) => b.thumbprint === thumbprint)) {
                return { ...user, roleIds: [...(user.roleIds ?? [])] };
              }
            }
            // A string, as the Wails runtime rejects a Go error.
            throw `user not found: no user bound to thumbprint "${thumbprint}"`;
          },
          AddCertBinding: async (id: string, thumbprint: string, notAfterUnix: number) => {
            maybeReject("UserBinding.AddCertBinding");
            const user = userStore.get(id);
            if (!user) throw new Error(`user "${id}" not found`);
            const bindings = (user.certBindings ?? []).filter((b) => b.thumbprint !== thumbprint);
            const binding: { thumbprint: string; kind: string; notAfter?: string } = {
              thumbprint,
              kind: "spki_sha256",
            };
            if (notAfterUnix) binding.notAfter = new Date(notAfterUnix * 1000).toISOString();
            user.certBindings = [...bindings, binding];
            user.updatedAt = new Date().toISOString();
            return { ...user, roleIds: [...(user.roleIds ?? [])] };
          },
          RemoveCertBinding: async (id: string, thumbprint: string) => {
            maybeReject("UserBinding.RemoveCertBinding");
            const user = userStore.get(id);
            if (!user) throw new Error(`user "${id}" not found`);
            user.certBindings = (user.certBindings ?? []).filter(
              (b) => b.thumbprint !== thumbprint,
            );
            user.updatedAt = new Date().toISOString();
            return { ...user, roleIds: [...(user.roleIds ?? [])] };
          },
        },
        VolumePoolBinding: {
          List: async () => {
            maybeReject("VolumePoolBinding.List");
            return Array.from(volumePoolStore.values())
              .sort((a, b) => a.name.localeCompare(b.name))
              .map(volumePoolView);
          },
          Get: async (name: string) => {
            maybeReject("VolumePoolBinding.Get");
            const p = volumePoolStore.get(name);
            if (!p) throw new Error(`volume pool "${name}" not found`);
            return {
              ...volumePoolView(p),
              nodeReports: [
                {
                  nodeId: "node-1",
                  state: "ready",
                  sizeBytes: p.capacityBytes,
                  freeBytes: p.capacityBytes,
                  detail: "mock",
                  reportedAt: p.updatedAt,
                },
              ],
            };
          },
          Create: async (req: {
            name: string;
            provider?: string;
            description?: string;
            capacityBytes?: number;
            overcommit?: number;
          }) => {
            maybeReject("VolumePoolBinding.Create");
            if (!req.name) throw new Error("volume pool name is required");
            if (volumePoolStore.has(req.name))
              throw new Error(`volume pool "${req.name}" already exists`);
            const overcommit = req.overcommit && req.overcommit > 0 ? req.overcommit : 1;
            if (overcommit < 1) throw new Error("overcommit must be >= 1.0");
            const now = new Date().toISOString();
            const p: MockVolumePool = {
              name: req.name,
              provider: req.provider || "dir",
              description: req.description || undefined,
              capacityBytes: req.capacityBytes ?? 0,
              reservedBytes: 0,
              usedBytes: 0,
              tenantCount: 0,
              nodes: { ready: 1, locked: 0, unavailable: 0, unmapped: 0 },
              overcommit,
              createdAt: now,
              updatedAt: now,
            };
            volumePoolStore.set(p.name, p);
            return volumePoolView(p);
          },
          Update: async (
            name: string,
            req: { description?: string; capacityBytes?: number; overcommit?: number },
          ) => {
            maybeReject("VolumePoolBinding.Update");
            const p = volumePoolStore.get(name);
            if (!p) throw new Error(`volume pool "${name}" not found`);
            if (req.overcommit !== undefined && req.overcommit < 1)
              throw new Error("overcommit must be >= 1.0");
            if (req.description !== undefined) p.description = req.description;
            if (req.capacityBytes !== undefined) p.capacityBytes = req.capacityBytes;
            if (req.overcommit !== undefined) p.overcommit = req.overcommit;
            p.updatedAt = new Date().toISOString();
            return volumePoolView(p);
          },
          Delete: async (name: string) => {
            maybeReject("VolumePoolBinding.Delete");
            if (!volumePoolStore.has(name)) throw new Error(`volume pool "${name}" not found`);
            const assigned = volumePoolAssignments.get(name) ?? [];
            if (assigned.length > 0) {
              throw new Error(
                `volume pool "${name}" has assigned tenants: ${assigned.map((a) => a.tenantId).join(", ")}`,
              );
            }
            volumePoolStore.delete(name);
          },
          ListTenants: async (name: string, pageSize: number, pageToken: string) => {
            maybeReject("VolumePoolBinding.ListTenants");
            if (!volumePoolStore.has(name)) throw new Error(`volume pool "${name}" not found`);
            volumePoolTenantPageCalls++;
            if (pageToken && volumePoolHoldTenantPages) {
              await new Promise<void>((resolve) => volumePoolTenantHolds.push(resolve));
            }
            if (!pageToken && volumePoolHoldFirstTenantPage) {
              await new Promise<void>((resolve) => volumePoolFirstTenantPageHolds.push(resolve));
            }
            const all = volumePoolAssignments.get(name) ?? [];
            const start = pageToken ? Number(pageToken) : 0;
            const end = pageSize > 0 ? start + pageSize : all.length;
            volumePoolTenantPagesAnswered++;
            return {
              tenants: all.slice(start, end),
              ...(end < all.length ? { nextPageToken: String(end) } : {}),
            };
          },
        },
        RoleBinding: {
          // The tenant arrives as tenant_id from the SDK (toSnake) or as
          // tenantId / tenant from a spec seeding roles directly; absent
          // means the default tenant.
          Create: async (req: {
            name: string;
            tenant?: string;
            tenantId?: string;
            tenant_id?: string;
            permissions?: string[];
          }) => {
            maybeReject("RoleBinding.Create");
            const id = fakeUUID();
            const now = new Date().toISOString();
            const tenantId = req.tenant_id || req.tenantId || req.tenant || "default";
            const role = {
              id,
              name: req.name,
              tenant: tenantId,
              tenantId,
              permissions: req.permissions ?? [],
              createdAt: now,
              updatedAt: now,
            };
            roleStore.set(id, role);
            return { ...role };
          },
          Get: async (id: string) => {
            maybeReject("RoleBinding.Get");
            const role = roleStore.get(id);
            if (!role) throw new Error(`role "${id}" not found`);
            return { ...role };
          },
          Update: async (req: {
            id: string;
            name?: string;
            tenant?: string;
            permissions?: string[];
          }) => {
            maybeReject("RoleBinding.Update");
            const role = roleStore.get(req.id);
            if (!role) throw new Error(`role "${req.id}" not found`);
            if (req.name !== undefined) role.name = req.name;
            if (req.tenant !== undefined) {
              role.tenant = req.tenant;
              role.tenantId = req.tenant;
            }
            if (req.permissions !== undefined) role.permissions = req.permissions;
            role.updatedAt = new Date().toISOString();
            return { ...role };
          },
          Delete: async (id: string) => {
            maybeReject("RoleBinding.Delete");
            roleStore.delete(id);
          },
          // Filters by the request's tenant (absent or empty = every tenant),
          // as GroupBinding.List does.
          List: async (req?: { tenant_id?: string; tenantId?: string }) => {
            maybeReject("RoleBinding.List");
            const tenantId = req?.tenant_id || req?.tenantId || "";
            const roles = Array.from(roleStore.values()).filter(
              (r) => tenantId === "" || r.tenant === tenantId,
            );
            return { roles, total: roles.length };
          },
          Assign: async (userId: string, roleId: string) => {
            maybeReject("RoleBinding.Assign");
            await maybeHold("RoleBinding.Assign");
            const user = userStore.get(userId);
            if (!user) throw new Error(`user "${userId}" not found`);
            const roleIds = user.roleIds ?? [];
            if (!roleIds.includes(roleId)) user.roleIds = [...roleIds, roleId];
          },
          Unassign: async (userId: string, roleId: string) => {
            maybeReject("RoleBinding.Unassign");
            await maybeHold("RoleBinding.Unassign");
            const user = userStore.get(userId);
            if (!user) throw new Error(`user "${userId}" not found`);
            user.roleIds = (user.roleIds ?? []).filter((id) => id !== roleId);
          },
          // Authorize mirrors cmd/qrdb/bindings_authorize.go: without an
          // identity the Go RBAC client refuses (InvalidIdentityError); an
          // identity holding the "admin" role is allowed; any other is
          // denied with the server's reason. A refused question (403) is
          // simulated with injectError("RoleBinding.Authorize", ...).
          Authorize: async (req: {
            identity?: { subject: string; tenant_id: string; roles?: string[] };
            resource: string;
            action: string;
          }) => {
            maybeReject("RoleBinding.Authorize");
            await maybeHold("RoleBinding.Authorize");
            const id = req.identity;
            if (!id || !id.subject || !id.tenant_id) {
              throw "transport: invalid identity: subject and tenant are required";
            }
            if ((id.roles ?? []).includes("admin")) {
              return { allowed: true };
            }
            return {
              allowed: false,
              reason: `unauthorized: ${id.subject} has no grant for ${req.resource}:${req.action}`,
            };
          },
          ListPermissions: async () => {
            maybeReject("RoleBinding.ListPermissions");
            return { categories: [] };
          },
          // The server decides what changed; the mock answers the report a
          // test seeds (roleReconcileReport), agreement when none.
          Reconcile: async (req?: { tenant_id?: string }) => {
            const state = getState();
            state.roleReconcileCalls = [
              ...(state.roleReconcileCalls ?? []),
              `Reconcile:${req?.tenant_id ?? ""}`,
            ];
            maybeReject("RoleBinding.Reconcile");
            const seeded = state.roleReconcileReport;
            if (seeded) return JSON.parse(JSON.stringify(seeded));
            return { tenant_id: req?.tenant_id || "default" };
          },
          ReconcileAllTenants: async () => {
            const state = getState();
            state.roleReconcileCalls = [...(state.roleReconcileCalls ?? []), "ReconcileAllTenants"];
            maybeReject("RoleBinding.ReconcileAllTenants");
            const seeded = state.roleReconcileAllReport;
            if (seeded) return JSON.parse(JSON.stringify(seeded));
            return { tenants: [{ tenant_id: "system" }] };
          },
          ListOwnPermissions: async () => {
            maybeReject("RoleBinding.ListOwnPermissions");
            return (
              getState().ownPermissions ?? [
                { name: "kv:get", resource: "kv", action: "get", scope: "self" },
                { name: "kv:put", resource: "kv", action: "put", scope: "self" },
                { name: "tenants:list", resource: "tenants", action: "list", scope: "cross" },
              ]
            );
          },
        },
        // Mirrors the server's /v1/abac/policies semantics: a duplicate name
        // conflicts, a missing one is not found, an update keeps created.
        ABACPolicyBinding: {
          Create: async (policy: MockABACPolicy) => {
            maybeReject("ABACPolicyBinding.Create");
            if (!policy?.metadata?.name)
              throw new Error("invalid policy: metadata.name is required");
            const tenant = policy.metadata.tenant || "default";
            const key = abacPolicyKey(tenant, policy.metadata.name);
            if (abacPolicyStore.has(key)) {
              throw new Error(`policy "${policy.metadata.name}" already exists`);
            }
            const now = new Date().toISOString();
            const stored = structuredClone({
              ...policy,
              metadata: { ...policy.metadata, tenant, created: now, updated: now },
            });
            abacPolicyStore.set(key, stored);
            return structuredClone(stored);
          },
          Get: async (tenantId: string, name: string) => {
            maybeReject("ABACPolicyBinding.Get");
            const p = abacPolicyStore.get(abacPolicyKey(tenantId, name));
            if (!p) throw new Error(`policy "${name}" not found`);
            return structuredClone(p);
          },
          List: async (tenantId: string) => {
            await maybeHold("ABACPolicyBinding.List");
            maybeReject("ABACPolicyBinding.List");
            const tenant = tenantId || "default";
            const policies = Array.from(abacPolicyStore.values())
              .filter((p) => p.metadata.tenant === tenant)
              .sort((a, b) => a.metadata.name.localeCompare(b.metadata.name))
              .map((p) => structuredClone(p));
            return { policies };
          },
          Update: async (policy: MockABACPolicy) => {
            // A held update settles (or rejects) only when the spec releases it.
            await maybeHold("ABACPolicyBinding.Update");
            maybeReject("ABACPolicyBinding.Update");
            const tenant = policy.metadata.tenant || "default";
            const key = abacPolicyKey(tenant, policy.metadata.name);
            const prev = abacPolicyStore.get(key);
            if (!prev) throw new Error(`policy "${policy.metadata.name}" not found`);
            // As PolicyService.UpdatePolicy: a document carrying metadata.updated
            // replaces only that version, and every write moves the version on.
            if (policy.metadata.updated && policy.metadata.updated !== prev.metadata.updated) {
              throw new Error(
                `service: abac policy "${policy.metadata.name}" in tenant "${tenant}" changed concurrently`,
              );
            }
            const updated = new Date(
              Math.max(Date.now(), Date.parse(prev.metadata.updated ?? "") + 1 || 0),
            ).toISOString();
            const stored = structuredClone({
              ...policy,
              metadata: { ...policy.metadata, tenant, created: prev.metadata.created, updated },
            });
            abacPolicyStore.set(key, stored);
            return structuredClone(stored);
          },
          Delete: async (tenantId: string, name: string) => {
            maybeReject("ABACPolicyBinding.Delete");
            if (!abacPolicyStore.delete(abacPolicyKey(tenantId, name))) {
              throw new Error(`policy "${name}" not found`);
            }
          },
        },
        // GroupBinding speaks the Go transport group types: requests and
        // responses use the keys tenantID, roleIDs, groupID and userID, as
        // cmd/qrdb/bindings_groups.go and sdk/typescript/src/group-wire.ts
        // define them.
        GroupBinding: {
          Create: async (req: {
            name: string;
            tenantID?: string;
            description?: string;
            roleIDs?: string[];
          }) => {
            maybeReject("GroupBinding.Create");
            const tenantID = req.tenantID || "default";
            for (const g of groupStore.values()) {
              if (g.tenantID === tenantID && g.name === req.name) {
                throw new Error(`group "${req.name}" already exists`);
              }
            }
            const id = fakeUUID();
            const now = new Date().toISOString();
            const group = {
              id,
              tenantID,
              name: req.name,
              description: req.description ?? "",
              roleIDs: [...(req.roleIDs ?? [])],
              createdAt: now,
              updatedAt: now,
            };
            groupStore.set(id, group);
            groupMembers.set(id, []);
            return { ...group, roleIDs: [...group.roleIDs] };
          },
          Get: async (id: string) => {
            maybeReject("GroupBinding.Get");
            const group = groupStore.get(id);
            if (!group) throw new Error(`group "${id}" not found`);
            return { ...group, roleIDs: [...group.roleIDs] };
          },
          GetByName: async (req: { name: string; tenantID?: string }) => {
            maybeReject("GroupBinding.GetByName");
            const tenantID = req.tenantID || "default";
            for (const g of groupStore.values()) {
              if (g.tenantID === tenantID && g.name === req.name) {
                return { ...g, roleIDs: [...g.roleIDs] };
              }
            }
            throw new Error(`group "${req.name}" not found`);
          },
          Update: async (req: {
            id: string;
            name?: string;
            description?: string;
            roleIDs?: string[];
          }) => {
            maybeReject("GroupBinding.Update");
            const group = groupStore.get(req.id);
            if (!group) throw new Error(`group "${req.id}" not found`);
            if (req.name !== undefined) group.name = req.name;
            if (req.description !== undefined) group.description = req.description;
            if (req.roleIDs !== undefined) group.roleIDs = [...req.roleIDs];
            group.updatedAt = new Date().toISOString();
            return { ...group, roleIDs: [...group.roleIDs] };
          },
          Delete: async (id: string) => {
            maybeReject("GroupBinding.Delete");
            groupStore.delete(id);
            groupMembers.delete(id);
          },
          List: async (req?: { tenantID?: string; page?: number; pageSize?: number }) => {
            maybeReject("GroupBinding.List");
            const groups = Array.from(groupStore.values())
              .filter(
                (g) =>
                  req?.tenantID === undefined || req.tenantID === "" || g.tenantID === req.tenantID,
              )
              .map((g) => ({ ...g, roleIDs: [...g.roleIDs] }));
            return { groups, total: groups.length, hasMore: false };
          },
          AddMember: async (userID: string, groupID: string) => {
            maybeReject("GroupBinding.AddMember");
            if (!groupStore.has(groupID)) throw new Error(`group "${groupID}" not found`);
            const members = groupMembers.get(groupID) ?? [];
            if (!members.includes(userID)) groupMembers.set(groupID, [...members, userID]);
          },
          RemoveMember: async (userID: string, groupID: string) => {
            maybeReject("GroupBinding.RemoveMember");
            if (!groupStore.has(groupID)) throw new Error(`group "${groupID}" not found`);
            groupMembers.set(
              groupID,
              (groupMembers.get(groupID) ?? []).filter((id) => id !== userID),
            );
          },
          Members: async (groupID: string) => {
            maybeReject("GroupBinding.Members");
            const group = groupStore.get(groupID);
            if (!group) throw new Error(`group "${groupID}" not found`);
            const members = (groupMembers.get(groupID) ?? []).map((userID) => ({
              userID,
              username: userStore.get(userID)?.username ?? userID,
              tenantID: group.tenantID,
            }));
            return { members };
          },
        },
        AuthFactorBinding: {
          Add: async (req: Record<string, unknown>) => {
            maybeReject("AuthFactorBinding.Add");
            const id = fakeUUID();
            const factor = {
              id,
              user_id: String(req.user_id ?? ""),
              type: req.type,
              label: req.label ?? "",
              credential: req.credential ?? "",
              metadata: req.metadata ?? {},
              registered_at: new Date().toISOString(),
              created_by: req.created_by ?? "admin",
            };
            authFactorStore.set(id, factor);
            authFactorSetVersion += 1;
            return { factor: { ...factor }, factor_set_version: authFactorSetVersion };
          },
          List: async (userID: string) => {
            await maybeHold("AuthFactorBinding.List");
            maybeReject("AuthFactorBinding.List");
            const factors = [...authFactorStore.values()]
              .filter((f) => f.user_id === userID)
              .map((f) => ({ ...f }));
            return { factors, total: factors.length, factor_set_version: authFactorSetVersion };
          },
          Get: async (factorID: string) => {
            maybeReject("AuthFactorBinding.Get");
            const factor = authFactorStore.get(factorID);
            if (!factor) throw new Error(`auth factor "${factorID}" not found`);
            return { ...factor };
          },
          Remove: async (factorID: string, force: boolean) => {
            maybeReject("AuthFactorBinding.Remove");
            const factor = authFactorStore.get(factorID);
            if (!factor) throw new Error(`auth factor "${factorID}" not found`);
            const active = [...authFactorStore.values()].filter(
              (f) => f.user_id === factor.user_id && !f.revoked_at,
            );
            if (!force && active.length === 1 && active[0].id === factorID) {
              throw new Error("refusing to remove the user's last active factor without force");
            }
            authFactorStore.set(factorID, { ...factor, revoked_at: new Date().toISOString() });
            authFactorSetVersion += 1;
          },
          Rotate: async (req: { old_factor_id: string; new_factor: Record<string, unknown> }) => {
            maybeReject("AuthFactorBinding.Rotate");
            const old = authFactorStore.get(req.old_factor_id);
            if (!old) throw new Error(`auth factor "${req.old_factor_id}" not found`);
            authFactorStore.set(req.old_factor_id, {
              ...old,
              revoked_at: new Date().toISOString(),
            });
            const id = fakeUUID();
            const factor = {
              id,
              user_id: old.user_id,
              type: req.new_factor.type,
              label: req.new_factor.label ?? "",
              credential: req.new_factor.credential ?? "",
              metadata: req.new_factor.metadata ?? {},
              registered_at: new Date().toISOString(),
              created_by: req.new_factor.created_by ?? "admin",
            };
            authFactorStore.set(id, factor);
            authFactorSetVersion += 1;
            return { ...factor };
          },
          Relabel: async (factorID: string, label: string) => {
            maybeReject("AuthFactorBinding.Relabel");
            const factor = authFactorStore.get(factorID);
            if (!factor) throw new Error(`auth factor "${factorID}" not found`);
            const next = { ...factor, label };
            authFactorStore.set(factorID, next);
            return { ...next };
          },
        },
        CertBinding: {
          // Wire fields here (csrPEM, certPEM, keyPEM) are literal camelCase,
          // matching cmd/qrdb/bindings_certs.go's IssueCertInput/EnrollCertRequest
          // and sdk/go/transport/auth_types.go — NOT the snake_case Wails IPC
          // convention most other bindings use.
          Issue: async (req: { username: string; csrPEM?: string; ttl?: string }) => {
            maybeReject("CertBinding.Issue");
            const serial = String(++certSerialCounter);
            const now = new Date().toISOString();
            const expiresAt = new Date(Date.now() + 365 * 24 * 60 * 60 * 1000).toISOString();
            certStore.set(serial, {
              serial,
              username: req.username,
              tenantID: "default",
              issuedAt: now,
              expiresAt,
              revoked: false,
            });
            const out: Record<string, unknown> = {
              // userID crosses the wire as a string (json:"userID,string").
              userID: "1",
              username: req.username,
              tenantID: "default",
              certPEM: "-----BEGIN CERTIFICATE-----\nmock-cert-pem\n-----END CERTIFICATE-----",
              serial,
              thumbprint: "mock-thumbprint",
              notAfter: expiresAt,
            };
            // No CSR supplied: the (real) binding generates a key pair
            // LOCALLY and returns it alongside the certificate.
            if (!req.csrPEM) {
              out.keyPEM = pemArmour("PRIVATE KEY", "mock-key-pem");
            }
            return out;
          },
          Enroll: async (req: { username: string; certPEM: string; chainPEM?: string }) => {
            maybeReject("CertBinding.Enroll");
            const serial = String(++certSerialCounter);
            const now = new Date().toISOString();
            const expiresAt = new Date(Date.now() + 365 * 24 * 60 * 60 * 1000).toISOString();
            certStore.set(serial, {
              serial,
              username: req.username,
              tenantID: "default",
              issuedAt: now,
              expiresAt,
              revoked: false,
            });
            // Bring-your-own: the cluster did not issue it, so no serial.
            return {
              userID: "2",
              username: req.username,
              tenantID: "default",
              certPEM: req.certPEM,
              thumbprint: "mock-thumbprint",
              notAfter: expiresAt,
            };
          },
          Export: async (_req: { certPEM: string; keyPEM: string; passphrase: string }) => {
            maybeReject("CertBinding.Export");
            return { pkcs12: "bW9jay1wa2NzMTItZGF0YQ==" };
          },
          Revoke: async (serial: string) => {
            maybeReject("CertBinding.Revoke");
            const cert = certStore.get(serial);
            if (!cert) throw new Error(`certificate "${serial}" not found`);
            cert.revoked = true;
          },
          List: async (_tenant: string) => {
            maybeReject("CertBinding.List");
            return { certs: Array.from(certStore.values()) };
          },
          // Delegation policies act on the caller's own tenant
          // (cmd/qrdb/bindings_certs.go); the request carries no tenant.
          PutDelegationPolicy: async (req: {
            principal: string;
            scope: string[];
            ttl?: string;
          }) => {
            maybeReject("CertBinding.PutDelegationPolicy");
            const s = getState();
            const own = s.callerTenant ?? "default";
            const ttl = !req.ttl ? "1h0m0s" : /^\d+h$/.test(req.ttl) ? `${req.ttl}0m0s` : req.ttl;
            const p = {
              tenantID: own,
              principal: req.principal,
              scope: [...(req.scope ?? [])],
              ttl,
            };
            const list = (s.delegationPolicies ?? []).filter(
              (x) => !(x.tenantID === own && x.principal === req.principal),
            );
            list.push(p);
            s.delegationPolicies = list;
            return p;
          },
          ListDelegationPolicies: async () => {
            maybeReject("CertBinding.ListDelegationPolicies");
            return [...(getState().delegationPolicies ?? [])];
          },
          DeleteDelegationPolicy: async (principal: string) => {
            maybeReject("CertBinding.DeleteDelegationPolicy");
            const s = getState();
            const own = s.callerTenant ?? "default";
            const before = s.delegationPolicies ?? [];
            const after = before.filter((x) => !(x.tenantID === own && x.principal === principal));
            if (after.length === before.length) {
              throw new Error(`delegation policy for "${principal}" not found`);
            }
            s.delegationPolicies = after;
          },
        },
        CollectionBinding: {
          Create: async (req: {
            database: string;
            name: string;
            id_strategy?: string;
            field_hash?: string;
          }) => {
            maybeReject("CollectionBinding.Create");
            const now = new Date().toISOString();
            const info = {
              name: req.name,
              database: req.database,
              id_strategy: req.id_strategy ?? "unix_nano",
              field_hash: req.field_hash,
              schema: {},
              document_count: 0,
              created_at: now,
            };
            collectionStore.set(`${req.database}/${req.name}`, info);
            if (!documentStore.has(`${req.database}/${req.name}`)) {
              documentStore.set(`${req.database}/${req.name}`, new Map());
            }
            return { ...info };
          },
          Get: async (database: string, name: string) => {
            maybeReject("CollectionBinding.Get");
            const key = `${database}/${name}`;
            const info = collectionStore.get(key);
            if (!info) throw new Error(`collection "${name}" not found`);
            // Recompute document_count from document store
            const docs = documentStore.get(key);
            const count = docs ? docs.size : 0;
            return { ...info, document_count: count };
          },
          List: async (database: string) => {
            maybeReject("CollectionBinding.List");
            const result: unknown[] = [];
            for (const [key, info] of collectionStore.entries()) {
              if (key.startsWith(`${database}/`)) {
                const docs = documentStore.get(key);
                const count = docs ? docs.size : 0;
                result.push({ ...info, document_count: count });
              }
            }
            return { collections: result };
          },
          Drop: async (database: string, name: string) => {
            maybeReject("CollectionBinding.Drop");
            const key = `${database}/${name}`;
            collectionStore.delete(key);
            documentStore.delete(key);
          },
          InsertDocument: async (req: {
            database: string;
            collection: string;
            document: Record<string, unknown>;
          }) => {
            maybeReject("CollectionBinding.InsertDocument");
            const key = `${req.database}/${req.collection}`;
            if (!collectionStore.has(key))
              throw new Error(`collection "${req.collection}" not found`);

            // Enforce unique index constraints before persisting the document.
            const indexBinding = (w.go as Record<string, unknown>)?.main as
              Record<string, unknown> | undefined;
            const ib = indexBinding?.IndexBinding as Record<string, unknown> | undefined;
            const liveIndexStore = ib?.__indexStore as
              | Map<
                  string,
                  {
                    name: string;
                    fieldName: string;
                    unique: boolean;
                    sparse: boolean;
                    numeric: boolean;
                    entries: Map<string, string[]>;
                  }
                >
              | undefined;

            if (liveIndexStore !== undefined) {
              const prefix = `${req.database}.${req.collection}.`;
              for (const [, idx] of liveIndexStore.entries()) {
                if (!idx.name.startsWith(prefix)) continue;
                if (!idx.unique) continue;
                const rawValue = req.document[idx.fieldName];
                if (rawValue === undefined || rawValue === null) continue;
                const fk = String(rawValue);
                if (idx.entries.has(fk)) {
                  throw new Error(
                    `unique constraint violation: index "${idx.name}" already contains value "${fk}"`,
                  );
                }
              }
            }

            const id = nextDocId.toString();
            nextDocId = nextDocId + BigInt(1);
            let docs = documentStore.get(key);
            if (!docs) {
              docs = new Map();
              documentStore.set(key, docs);
            }
            docs.set(id, { ...req.document });

            // Update schema from document fields.
            const info = collectionStore.get(key)!;
            const schema = { ...(info.schema ?? {}) };
            for (const field of Object.keys(req.document)) {
              if (schema[field] === undefined) {
                const val = req.document[field];
                if (typeof val === "boolean") schema[field] = "BOOLEAN";
                else if (typeof val === "number")
                  schema[field] = Number.isInteger(val) ? "BIGINT" : "DOUBLE";
                else if (typeof val === "object" && val !== null) schema[field] = "JSON";
                else schema[field] = "VARCHAR";
              }
            }
            collectionStore.set(key, { ...info, schema });

            // Live-index the new document into any matching indexes.
            const indexDoc = ib?.__indexDocument as
              | ((db: string, col: string, docId: string, doc: Record<string, unknown>) => void)
              | undefined;
            if (indexDoc !== undefined) {
              indexDoc(req.database, req.collection, id, req.document);
            }

            return { id };
          },
          GetDocument: async (database: string, collection: string, idStr: string) => {
            maybeReject("CollectionBinding.GetDocument");
            const key = `${database}/${collection}`;
            const docs = documentStore.get(key);
            if (!docs) throw new Error(`collection "${collection}" not found`);
            const doc = docs.get(idStr);
            if (!doc) throw new Error(`document "${idStr}" not found`);
            return { id: idStr, document: { ...doc } };
          },
          UpdateDocument: async (req: {
            database: string;
            collection: string;
            id: string;
            document: Record<string, unknown>;
          }) => {
            maybeReject("CollectionBinding.UpdateDocument");
            const key = `${req.database}/${req.collection}`;
            const docs = documentStore.get(key);
            if (!docs) throw new Error(`collection "${req.collection}" not found`);
            if (!docs.has(req.id)) throw new Error(`document "${req.id}" not found`);
            docs.set(req.id, { ...req.document });
          },
          DeleteDocument: async (database: string, collection: string, idStr: string) => {
            maybeReject("CollectionBinding.DeleteDocument");
            const key = `${database}/${collection}`;
            const docs = documentStore.get(key);
            if (!docs) throw new Error(`collection "${collection}" not found`);
            docs.delete(idStr);
          },
          ListDocuments: async (req: {
            database: string;
            collection: string;
            page_size?: number;
            page_token?: string;
          }) => {
            maybeReject("CollectionBinding.ListDocuments");
            const key = `${req.database}/${req.collection}`;
            const docs = documentStore.get(key);
            if (!docs) return { documents: [], next_page_token: "", total_count: 0 };
            const all: { id: string; document: Record<string, unknown> }[] = [];
            for (const [id, doc] of docs.entries()) {
              all.push({ id, document: { ...doc } });
            }
            return { documents: all, next_page_token: "", total_count: all.length };
          },
        },
        DatabaseBinding: {
          Create: async (req: {
            name: string;
            backend: string;
            protocol?: {
              mysql: boolean;
              postgresql: boolean;
              etcd?: { enabled: boolean; listenAddr: string; advertiseClientUrls?: string[] };
            };
            barrier?: {
              enabled: boolean;
              mode?: string;
              secret?: string;
              sharesRequired?: number;
              sharesTotal?: number;
            };
          }) => {
            maybeReject("DatabaseBinding.Create");
            const s = getState();
            // Mirrors ResolveBinding: the etcd protocol needs the raft backend.
            if (req.protocol?.etcd?.enabled === true && req.backend !== "raft") {
              throw new Error(
                `database: the etcd protocol on database "${req.name}" requires backend "raft", not "${req.backend || "pebble"}"`,
              );
            }
            const db: Record<string, unknown> = {
              name: req.name,
              backend: req.backend || "pebble",
              status: "open",
            };
            // Mirrors DatabaseBarrierManager.EnsureBarrier for a Shamir
            // barrier, in its order: refused, with nothing created, when it
            // carries a secret (ShamirSecretNotAllowedError), on a node with
            // no share-holder custody (ShamirCustodyNotConfiguredError), or
            // with an M-of-N the seal cannot split (BarrierCreateError
            // wrapping seal.ErrShamirThresholdInvalid); otherwise registered
            // sealed at its M-of-N until its holders' custody is initialized.
            // No secret is stored.
            if (req.barrier?.enabled === true && req.barrier.mode === "shamir") {
              if (req.barrier.secret) {
                throw new Error(
                  `database: the shamir barrier of database "${req.name}" takes no secret: its key is split to its share holders`,
                );
              }
              if (s.databaseShamirCustody === false) {
                throw new Error(
                  `database: no share-holder custody is configured for the shamir barrier of database "${req.name}"`,
                );
              }
              const m = req.barrier.sharesRequired ?? 0;
              const n = req.barrier.sharesTotal ?? 0;
              if (m < 2 || m > n) {
                throw new Error(
                  `database: failed to create barrier for database "${req.name}": quicraft/seal: shamir threshold must be >= 2 and <= total shares`,
                );
              }
              db.barrier = { enabled: true, mode: "shamir", sharesRequired: m, sharesTotal: n };
              db.status = "sealed";
            }
            // Preserve protocol field so DatabaseInfo.protocol is populated.
            if (req.protocol !== undefined) {
              db.protocol = { ...req.protocol };
            }
            s.databases.push(db as unknown as (typeof s.databases)[0]);
            return db;
          },
          Get: async (name: string) => {
            maybeReject("DatabaseBinding.Get");
            const s = getState();
            const db = s.databases.find((d: { name: string }) => d.name === name);
            if (!db) throw new Error(`database "${name}" not found`);
            return db;
          },
          // Mirrors DatabaseService.DatabaseBarrierStatus through the desktop
          // binding: a database with no barrier is unknown to the barrier
          // registry, and a barrier never initialized carries the Go zero time.
          BarrierStatus: async (name: string) => {
            maybeReject("DatabaseBinding.BarrierStatus");
            const s = getState();
            const db = s.databases.find((d: { name: string }) => d.name === name) as
              | (Record<string, unknown> & {
                  status?: string;
                  barrier?: { enabled?: boolean; mode?: string };
                })
              | undefined;
            if (!db) throw new Error(`database "${name}" not found`);
            if (db.barrier?.enabled !== true) throw new Error("qrdb/seal: tenant not found");
            const initializedAt = s.databaseBarrierInitializedAt?.[name];
            return {
              sealed: db.status === "sealed",
              // The barrier's strategy ID: passphrase by default, shamir, or
              // a registered device strategy (WithBarrierStrategyRegistry).
              // Like StorageBarrier.Status, a barrier never initialized
              // reports no strategy.
              strategy: initializedAt === undefined ? "" : db.barrier.mode || "passphrase",
              hardware_backed: false,
              initialized_at: initializedAt ?? "0001-01-01T00:00:00Z",
            };
          },
          // Seal / Unseal mirror DatabaseBinding.Seal and .Unseal: a database
          // with no barrier is refused, a Shamir database is refused both
          // (DatabaseService.SealDatabase returns
          // seal.ErrShamirBarrierRequiresQuorum before changing state, and a
          // Shamir barrier unseals only through its holders' quorum), a
          // sealed database reports status "sealed", and a passphrase
          // database unseals only with the passphrase recorded in
          // databasePassphrases (any secret when none is recorded). A
          // database in databaseSealDrainTimeout is sealed and then the call
          // fails with the drain timeout, as the service does.
          Seal: async (name: string) => {
            maybeReject("DatabaseBinding.Seal");
            const s = getState();
            const db = s.databases.find((d: { name: string }) => d.name === name) as
              | (Record<string, unknown> & {
                  status?: string;
                  barrier?: { enabled?: boolean; mode?: string };
                })
              | undefined;
            if (!db) throw new Error(`database "${name}" not found`);
            if (db.barrier?.enabled !== true) throw new Error("qrdb/seal: tenant not found");
            if (db.barrier.mode === "shamir") {
              throw new Error("seal: shamir barrier requires a seal quorum of share holders");
            }
            db.status = "sealed";
            if (s.databaseSealDrainTimeout?.includes(name) === true) {
              throw new Error(
                "qrdb/seal/quiesce: in-flight work did not drain before the barrier sealed: after 5s, stores still in flight: kv",
              );
            }
          },
          Unseal: async (name: string, secret: string) => {
            maybeReject("DatabaseBinding.Unseal");
            const s = getState();
            const db = s.databases.find((d: { name: string }) => d.name === name) as
              | (Record<string, unknown> & {
                  status?: string;
                  barrier?: { enabled?: boolean; mode?: string };
                })
              | undefined;
            if (!db) throw new Error(`database "${name}" not found`);
            if (db.barrier?.enabled !== true) throw new Error("qrdb/seal: tenant not found");
            if (db.barrier.mode === "shamir") {
              throw new Error(
                "qrdb/seal: a Shamir barrier unseals through a quorum of its share holders",
              );
            }
            const want = s.databasePassphrases?.[name];
            if (want !== undefined && secret !== want) throw new Error("seal: invalid passphrase");
            db.status = "open";
          },
          List: async () => {
            maybeReject("DatabaseBinding.List");
            return getState().databases;
          },
          Drop: async (name: string) => {
            maybeReject("DatabaseBinding.Drop");
            const s = getState();
            s.databases = s.databases.filter((d: { name: string }) => d.name !== name);
          },
          // UpdateProtocol mirrors DatabaseBinding.UpdateProtocol: the Go
          // UpdateDatabaseProtocolRequest is {mysql, postgresql}.
          UpdateProtocol: async (
            name: string,
            protocol: { mysql: boolean; postgresql: boolean },
          ) => {
            maybeReject("DatabaseBinding.UpdateProtocol");
            const s = getState();
            const db = s.databases.find((d: { name: string }) => d.name === name) as
              Record<string, unknown> | undefined;
            if (!db) throw new Error(`database "${name}" not found`);
            // Store under `protocol` to match SDK DatabaseInfo.protocol field.
            db.protocol = { ...protocol };
            return db;
          },
          // UpdateEtcd mirrors DatabaseBinding.UpdateEtcd: the Go
          // UpdateDatabaseEtcdRequest {enabled, listenAddr, advertiseClientUrls}
          // replaces the database's etcd listener; the SQL protocols stay.
          UpdateEtcd: async (
            name: string,
            etcd: { enabled: boolean; listenAddr: string; advertiseClientUrls?: string[] },
          ) => {
            maybeReject("DatabaseBinding.UpdateEtcd");
            const s = getState();
            const db = s.databases.find((d: { name: string }) => d.name === name) as
              Record<string, unknown> | undefined;
            if (!db) throw new Error(`database "${name}" not found`);
            const current = (db.protocol ?? { mysql: false, postgresql: false }) as Record<
              string,
              unknown
            >;
            db.protocol = { ...current, etcd: { ...etcd } };
            return db;
          },
          // UpdateSQL mirrors DatabaseBinding.UpdateSQL: the Go
          // UpdateDatabaseSQLRequest is {sql: {concurrency}}; an absent sql
          // restores the defaults.
          UpdateSQL: async (name: string, req: { sql?: { concurrency?: string } }) => {
            maybeReject("DatabaseBinding.UpdateSQL");
            const s = getState();
            const db = s.databases.find((d: { name: string }) => d.name === name) as
              Record<string, unknown> | undefined;
            if (!db) throw new Error(`database "${name}" not found`);
            if (req.sql === undefined) {
              delete db.sql;
            } else {
              db.sql = { ...req.sql };
            }
            return db;
          },
          // UpdateCompaction mirrors DatabaseBinding.UpdateCompaction: the Go
          // UpdateDatabaseCompactionRequest is {compaction: {mode,
          // retainRevisions, retainPeriod}}; an absent compaction turns the
          // policy off.
          UpdateCompaction: async (
            name: string,
            req: {
              compaction?: { mode?: string; retainRevisions?: number; retainPeriod?: string };
            },
          ) => {
            maybeReject("DatabaseBinding.UpdateCompaction");
            const s = getState();
            const db = s.databases.find((d: { name: string }) => d.name === name) as
              Record<string, unknown> | undefined;
            if (!db) throw new Error(`database "${name}" not found`);
            if (req.compaction === undefined) {
              delete db.compaction;
            } else {
              db.compaction = { ...req.compaction };
            }
            return db;
          },
          UpdateRaft: async (name: string, req: unknown) => {
            // The binding takes *transport.UpdateDatabaseRaftRequest: {raft: {...}}.
            const raft = settingsEnvelope("DatabaseBinding.UpdateRaft", req, "raft");
            maybeReject("DatabaseBinding.UpdateRaft");
            const s = getState();
            const db = s.databases.find((d: { name: string }) => d.name === name) as
              Record<string, unknown> | undefined;
            if (!db) throw new Error(`database "${name}" not found`);
            db.raft = raft;
            return db;
          },
          UpdateBarrier: async (name: string, req: unknown) => {
            // The binding takes *transport.UpdateDatabaseBarrierRequest: {barrier: {...}}.
            const barrier = settingsEnvelope("DatabaseBinding.UpdateBarrier", req, "barrier");
            maybeReject("DatabaseBinding.UpdateBarrier");
            const s = getState();
            const db = s.databases.find((d: { name: string }) => d.name === name) as
              Record<string, unknown> | undefined;
            if (!db) throw new Error(`database "${name}" not found`);
            // As pkg/database Manager.updateBarrier: the barrier is fixed at
            // creation; only bookkeeping that keeps it, its strategy and its
            // M-of-N unchanged is accepted.
            type Barrier = {
              enabled?: boolean;
              mode?: string;
              shares_required?: number;
              shares_total?: number;
            };
            const want = (barrier ?? {}) as Barrier;
            const have = (db.barrier ?? {}) as Barrier;
            const modeOf = (b: Barrier): string => b.mode || "passphrase";
            let direction = "";
            if (want.enabled && !have.enabled) direction = "enable";
            else if (!want.enabled && have.enabled) direction = "disable";
            else if (want.enabled && modeOf(want) !== modeOf(have))
              direction = "change the strategy of";
            else if (
              want.enabled &&
              modeOf(want) === "shamir" &&
              (want.shares_required !== have.shares_required ||
                want.shares_total !== have.shares_total)
            ) {
              direction = "change the M-of-N of";
            }
            if (direction !== "") {
              throw (
                `database: cannot ${direction} the encryption barrier for database ${JSON.stringify(name)} ` +
                "after creation: no re-encryption migration is available; " +
                "create the database with the desired barrier configuration instead"
              );
            }
            db.barrier = barrier;
            return db;
          },
          UpdateConnection: async (name: string, req: unknown) => {
            // The binding takes *transport.UpdateDatabaseConnectionRequest: {connection: {...}}.
            const connection = settingsEnvelope(
              "DatabaseBinding.UpdateConnection",
              req,
              "connection",
            );
            maybeReject("DatabaseBinding.UpdateConnection");
            const s = getState();
            const db = s.databases.find((d: { name: string }) => d.name === name) as
              Record<string, unknown> | undefined;
            if (!db) throw new Error(`database "${name}" not found`);
            db.connection = connection;
            return db;
          },
          Scale: async (name: string, targetReplicas: number) => {
            maybeReject("DatabaseBinding.Scale");
            const s = getState();
            const db = s.databases.find((d: { name: string }) => d.name === name) as
              Record<string, unknown> | undefined;
            if (!db) throw new Error(`database "${name}" not found`);
            db.replicas = targetReplicas;
            return db;
          },
        },
        SQLBinding: {
          Execute: async (query: string, _database?: string) => {
            maybeReject("SQLBinding.Execute");
            const q = (query ?? "").trim();
            if (!q) {
              throw new Error("query is empty");
            }
            // Parse a handful of patterns used in e2e tests.
            const upper = q.toUpperCase();
            if (/^SELECT\s+1\s*$/.test(upper)) {
              return {
                columns: ["?column?"],
                rows: [{ "?column?": 1 }],
                rowCount: 1,
                duration: "0.5ms",
              };
            }
            if (/^SELECT\s+\*\s+FROM\s+KV\s*$/i.test(q)) {
              useDatabase("");
              const kvRows: Record<string, string>[] = [];
              for (const [k, v] of kvStore.entries()) {
                kvRows.push({ key: k, value: v });
              }
              return {
                columns: ["key", "value"],
                rows: kvRows,
                rowCount: kvRows.length,
                duration: "1.2ms",
              };
            }
            if (/^SELECT\s+\*\s+FROM\s+DATAPOINTS\s*$/i.test(q)) {
              return {
                columns: ["metric", "value", "timestamp_ns"],
                rows: [],
                rowCount: 0,
                duration: "0.8ms",
              };
            }
            if (/^SELECT\s+\*\s+FROM\s+NAMESPACES\s*$/i.test(q)) {
              return {
                columns: ["name", "dimensions"],
                rows: [],
                rowCount: 0,
                duration: "0.6ms",
              };
            }
            // Anything else: simulate an invalid query error.
            throw new Error(`syntax error: unrecognized query: ${q}`);
          },
        },
        ConfigBinding: {
          Initialized: async () => {
            maybeReject("ConfigBinding.Initialized");
            return { initialized: getState().configInitialized };
          },
          IsEmbeddedAvailable: async () => {
            return true;
          },
        },
        ConnectionManagerBinding: (() => {
          // Track saved profiles so Connect can determine isEmbedded.
          const savedProfiles: Record<string, Record<string, unknown>> = {};
          // The profile RestoreEmbedded connected, if any (the desktop binding
          // saves or reuses an embedded profile and makes it active).
          const restored = (): Record<string, unknown> | undefined =>
            (getState() as { restoredProfile?: Record<string, unknown> }).restoredProfile;
          const restoredConnected = (): boolean =>
            (getState() as { restoredConnected?: boolean }).restoredConnected === true;
          const listProfiles = (): Array<Record<string, unknown>> => {
            const s = getState();
            const list: Array<Record<string, unknown>> = [];
            if (s.configInitialized) {
              const profileType = s.profileType ?? "embedded";
              list.push({
                id: "mock-profile-1",
                name: "Local Database",
                type: profileType,
                ...(profileType === "embedded"
                  ? { embedded: { dataDir: "/mock/data" } }
                  : {
                      external: {
                        transport: "unix",
                        address: "/mock/run/qrdbd.sock",
                      },
                    }),
                serverMode: s.serverMode,
                createdAt: "2026-01-01T00:00:00Z",
              });
            }
            const r = restored();
            if (r) list.push(r);
            return list;
          };
          // A saved profile, else the listed one: the binding reads the type of every profile.
          const profileById = (id: string): Record<string, unknown> | undefined =>
            savedProfiles[id] ?? listProfiles().find((p) => p.id === id);
          return {
            ListProfiles: async () => {
              return listProfiles();
            },
            SaveProfile: async (profile: Record<string, unknown>) => {
              if (profile.id) savedProfiles[profile.id as string] = profile;
            },
            DeleteProfile: async (id: string) => {
              delete savedProfiles[id];
            },
            Connect: async (profileId: string) => {
              maybeReject("ConnectionManagerBinding.Connect");
              if (profileId === restored()?.id) {
                (getState() as { restoredConnected?: boolean }).restoredConnected = true;
                return { profileId, status: "connected", isEmbedded: true };
              }
              const s = getState();
              const profile = profileById(profileId);
              const isEmbedded = profile?.type === "embedded";
              (window as unknown as Record<string, unknown>).__lastConnectProfileId = profileId;
              // Connecting an embedded profile starts its server, and the Go
              // binding saves the config it started (StartEmbedded), the
              // listed mock profile's included.
              const startedConfig = isEmbedded
                ? profile?.embedded
                : profile === undefined &&
                    profileId === "mock-profile-1" &&
                    s.configInitialized &&
                    (s.profileType ?? "embedded") === "embedded"
                  ? { dataDir: "/mock/data" }
                  : undefined;
              if (startedConfig !== undefined) {
                const saved = s as {
                  embeddedSavedConfig?: boolean;
                  embeddedSavedConfigValue?: unknown;
                };
                saved.embeddedSavedConfig = true;
                saved.embeddedSavedConfigValue = startedConfig;
              }
              // Embedded profiles auto-initialize their in-process seal barrier
              // on Connect (see initEmbeddedBarrier in embedded_barrier.go) —
              // EXCEPT shamir-mode barriers, which the desktop SealBinding
              // reports as uninitialized until InitializeShamir runs (the
              // ConnectionManager wizard depends on this to drive the
              // share-free officer enrollment flow). Mirror that here.
              const embedded = profile?.embedded as { sealConfig?: { mode?: string } } | undefined;
              const sealMode = embedded?.sealConfig?.mode ?? "none";
              if (isEmbedded && sealMode !== "shamir" && !s.sealStatus.initialized) {
                s.sealStatus.initialized = true;
                s.sealStatus.sealed = false;
                s.configInitialized = true;
              }
              if (isEmbedded && sealMode === "shamir" && !s.configInitialized) {
                // The profile exists and the server is running; only the
                // barrier awaits its shamir ceremony.
                s.configInitialized = true;
              }
              let status: string;
              if (!s.configInitialized) {
                status = "needs-init";
              } else if (s.sealStatus.initialized && s.sealStatus.sealed) {
                status = "sealed";
              } else {
                status = "connected";
              }
              return { profileId, status, isEmbedded };
            },
            Disconnect: async (profileId: string) => {
              maybeReject("ConnectionManagerBinding.Disconnect");
              // Only the restored profile tracks its connection in the mock.
              if (profileId === restored()?.id) {
                (getState() as { restoredConnected?: boolean }).restoredConnected = false;
              }
            },
            GetState: async (profileId: string) => {
              const s = getState();
              if (profileId === restored()?.id) {
                return {
                  profileId,
                  status: restoredConnected() ? "connected" : "disconnected",
                  isEmbedded: true,
                };
              }
              const profile = profileById(profileId);
              const isEmbedded = profile?.type === "embedded";
              if (!s.configInitialized) {
                return { profileId, status: "disconnected", isEmbedded };
              }
              // If the server is initialized but sealed, report sealed so the
              // app routes to the unseal screen rather than the main app.
              if (s.sealStatus.initialized && s.sealStatus.sealed) {
                return { profileId, status: "sealed", isEmbedded };
              }
              return { profileId, status: "connected", isEmbedded };
            },
            SetActive: async (_profileId: string) => {
              // no-op in mock
            },
            GetActiveProfileID: async () => {
              const s = getState();
              const r = restored();
              if (r && restoredConnected()) return r.id as string;
              return s.configInitialized ? "mock-profile-1" : "";
            },
            IsEmbeddedAvailable: async () => {
              return true;
            },
          };
        })(),
        TenantBinding: {
          Create: async (req: {
            id: string;
            name: string;
            isolation_type?: string;
            data_root?: string;
            barrier_auto_unseal?: boolean;
            admin_username: string;
            admin_csr_pem?: string;
            admin_cert_pem?: string;
            admin_chain_pem?: string;
            trust_anchors_pem?: string;
          }) => {
            maybeReject("TenantBinding.Create");
            // Record the raw request so tests can assert exactly what the
            // SDK submitted (mirrors the DatabaseBinding.Create capture
            // pattern used by the database wizard specs).
            (window as unknown as Record<string, unknown>).__tenantCreateReq = req;
            if (!req.admin_username) {
              throw new Error("admin_username is required");
            }
            if (!req.admin_csr_pem && !req.admin_cert_pem) {
              throw new Error("exactly one of admin_csr_pem or admin_cert_pem is required");
            }
            const s = getState();
            const now = new Date().toISOString();
            const info: Record<string, unknown> = {
              id: req.id,
              name: req.name,
              isolation_type: req.isolation_type ?? "prefix",
              quotas: null,
              created_at: now,
              updated_at: now,
            };
            if (req.data_root) {
              info.data_root = req.data_root;
            }
            s.tenants.push(info as unknown as MockTenantInfo);
            if (req.trust_anchors_pem) {
              s.trustAnchors ??= {};
              s.trustAnchors[req.id] = [
                {
                  fingerprint: `mock-fp-${req.id}`,
                  subject: "CN=Mock Root CA",
                  not_before: now,
                  not_after: new Date(Date.now() + 10 * 365 * 24 * 60 * 60 * 1000).toISOString(),
                  cert_pem: req.trust_anchors_pem,
                  added_at: now,
                },
              ];
            }
            return {
              tenant: { ...info },
              admin: {
                // user_id crosses the wire as a string
                // (json:"user_id,omitempty,string").
                user_id: req.admin_cert_pem ? "0" : "1",
                username: req.admin_username,
                cert_pem: req.admin_csr_pem
                  ? "-----BEGIN CERTIFICATE-----\nmock-admin-cert-pem\n-----END CERTIFICATE-----"
                  : (req.admin_cert_pem ?? ""),
                serial: req.admin_csr_pem ? "mock-admin-serial" : undefined,
                thumbprint: "mock-admin-thumbprint",
                awaits_barrier_init: false,
              },
            };
          },
          Get: async (tenantId: string) => {
            maybeReject("TenantBinding.Get");
            const s = getState();
            const t = s.tenants.find((t: { id: string }) => t.id === tenantId);
            if (!t) throw new Error(`tenant "${tenantId}" not found`);
            return { tenant: { ...t } };
          },
          List: async () => {
            maybeReject("TenantBinding.List");
            const s = getState();
            return { tenants: s.tenants.map((t: MockTenantInfo) => ({ ...t })) };
          },
          Delete: async (tenantId: string) => {
            maybeReject("TenantBinding.Delete");
            const s = getState();
            const idx = s.tenants.findIndex((t: { id: string }) => t.id === tenantId);
            if (idx === -1) throw new Error(`tenant "${tenantId}" not found`);
            const [gone] = s.tenants.splice(idx, 1);
            (s.deletedTenants ??= []).push({
              id: gone.id,
              name: gone.name,
              isolation_type: gone.isolation_type,
              created_at: gone.created_at,
              deleted_at: new Date().toISOString(),
            });
          },
          BarrierInit: async (_req: unknown) => {
            maybeReject("TenantBinding.BarrierInit");
          },
          // TenantBinding.BarrierUnseal: credential barriers only, with the
          // passphrase base64 in `key` (the Go field is []byte).
          BarrierUnseal: async (req: { tenant_id: string; key: string }) => {
            maybeReject("TenantBinding.BarrierUnseal");
            const s = getState();
            const tb = s.tenantBarriers?.[req.tenant_id];
            if (!tb) throw new Error(`tenant "${req.tenant_id}" barrier not initialized`);
            if (tb.strategy === "shamir") {
              throw new Error(
                "qrdb/seal: a Shamir barrier unseals through a quorum of its share holders",
              );
            }
            if (tb.passphrase !== undefined && atob(req.key) !== tb.passphrase) {
              throw new Error("tenant barrier: decryption failed: invalid credentials");
            }
            tb.sealed = false;
          },
          BarrierStatus: async (tenantId: string) => {
            maybeReject("TenantBinding.BarrierStatus");
            const s = getState();
            const tb = s.tenantBarriers?.[tenantId];
            if (!tb) throw new Error(`tenant "${tenantId}" barrier not initialized`);
            return {
              tenant_id: tenantId,
              sealed: tb.sealed,
              initialized: tb.initialized,
              strategy: tb.strategy,
              hardware_backed: false,
              shamir_threshold: tb.shamir_threshold ?? 0,
              shamir_total: tb.shamir_total ?? 0,
            };
          },
          // TenantBinding.Update(tenantID, req): the path id wins over
          // req.tenant_id, as in the Go binding; only present fields apply.
          Update: async (
            tenantId: string,
            req: {
              tenant_id?: string;
              name?: string;
              isolation_type?: string;
              description?: string | null;
              metadata?: Record<string, string>;
              status?: "active" | "suspended" | "disabled";
            },
          ) => {
            maybeReject("TenantBinding.Update");
            const s = getState();
            const t = s.tenants.find((t: { id: string }) => t.id === tenantId);
            if (!t) throw new Error(`tenant "${tenantId}" not found`);
            if (req?.name) t.name = req.name;
            if (req?.isolation_type) t.isolation_type = req.isolation_type;
            // As the server: "" and {} clear, and a cleared field is absent.
            if (req?.description !== undefined && req.description !== null) {
              if (req.description === "") delete t.description;
              else t.description = req.description;
            }
            if (req?.metadata !== undefined && req.metadata !== null) {
              if (Object.keys(req.metadata).length === 0) delete t.metadata;
              else t.metadata = { ...req.metadata };
            }
            if (req?.status !== undefined) {
              // pkg/tenant/status.go: active->suspended|disabled,
              // suspended->active|disabled, disabled->active.
              // A record with no (or an unknown) status may move to any
              // known one, so an administrator can repair it.
              const from: string = t.status ?? "";
              const allowed: Record<string, string[]> = {
                active: ["suspended", "disabled"],
                suspended: ["active", "disabled"],
                disabled: ["active"],
              };
              if (req.status !== from) {
                if (from in allowed && !allowed[from]?.includes(req.status)) {
                  throw new Error(
                    `tenant: cannot transition tenant ${tenantId} from "${from}" to "${req.status}"`,
                  );
                }
                t.status = req.status;
              }
            }
            t.updated_at = new Date().toISOString();
            return { tenant: { ...t } };
          },
          // TenantBinding.BarrierSeal(tenantID): seals the tenant's barrier.
          BarrierSeal: async (tenantId: string) => {
            maybeReject("TenantBinding.BarrierSeal");
            const s = getState();
            const tb = s.tenantBarriers?.[tenantId];
            if (!tb) throw new Error(`tenant "${tenantId}" barrier not initialized`);
            // TenantService.TenantBarrierSeal refuses a Shamir barrier: only a
            // holder quorum with op=seal seals it.
            if (tb.strategy === "shamir") {
              throw new Error("seal: shamir barrier requires a seal quorum of share holders");
            }
            tb.sealed = true;
          },
          // TenantBinding.ListDeleted(req): one page of retired tenant ids.
          // page_token is the index of the first record on the page.
          ListDeleted: async (req?: { page_size?: number; page_token?: string }) => {
            maybeReject("TenantBinding.ListDeleted");
            const s = getState();
            const all = s.deletedTenants ?? [];
            const start = req?.page_token ? Number(req.page_token) : 0;
            const size = req?.page_size && req.page_size > 0 ? req.page_size : 100;
            const end = start + size;
            return {
              tombstones: all.slice(start, end).map((d) => ({ ...d })),
              next_page_token: end < all.length ? String(end) : undefined,
            };
          },
          // TenantBinding.ReconcileDeleted(): the node's reclaim pass. A
          // partial failure answers its report (failed list) with no error.
          ReconcileDeleted: async () => {
            maybeReject("TenantBinding.ReconcileDeleted");
            const s = getState();
            return s.reconcileReport ?? { inspected: (s.deletedTenants ?? []).length };
          },
          UpdateQuotas: async (req: { tenant_id: string; quotas: MockTenantInfo["quotas"] }) => {
            maybeReject("TenantBinding.UpdateQuotas");
            const s = getState();
            const t = s.tenants.find((t: { id: string }) => t.id === req.tenant_id);
            if (!t) throw new Error(`tenant "${req.tenant_id}" not found`);
            t.quotas = req.quotas ?? null;
            t.updated_at = new Date().toISOString();
            return { tenant: { ...t } };
          },
          UpdateEntitlements: async (req: {
            tenant_id: string;
            entitlements: MockTenantInfo["entitlements"];
          }) => {
            maybeReject("TenantBinding.UpdateEntitlements");
            const s = getState();
            const t = s.tenants.find((t: { id: string }) => t.id === req.tenant_id);
            if (!t) throw new Error(`tenant "${req.tenant_id}" not found`);
            t.entitlements = req.entitlements ?? null;
            t.updated_at = new Date().toISOString();
            return { tenant: { ...t } };
          },
          // cmd/qrdb/bindings_tenant.go AddTrustAnchors takes (tenantID,
          // certsPEM string) directly, like its ListTrustAnchors/
          // RemoveTrustAnchor siblings below.
          AddTrustAnchors: async (tenantId: string, certsPem: string) => {
            maybeReject("TenantBinding.AddTrustAnchors");
            const s = getState();
            confineToCaller(tenantId, "add trust anchors");
            const now = new Date().toISOString();
            s.trustAnchors ??= {};
            const existing = s.trustAnchors[tenantId] ?? [];
            s.trustAnchors[tenantId] = [
              ...existing,
              {
                fingerprint: `mock-fp-${existing.length + 1}`,
                subject: "CN=Mock CA",
                not_before: now,
                not_after: new Date(Date.now() + 10 * 365 * 24 * 60 * 60 * 1000).toISOString(),
                cert_pem: certsPem,
                added_at: now,
              },
            ];
            return { anchors: [...s.trustAnchors[tenantId]] };
          },
          ListTrustAnchors: async (tenantId: string) => {
            maybeReject("TenantBinding.ListTrustAnchors");
            const s = getState();
            confineToCaller(tenantId, "list trust anchors");
            return { anchors: [...(s.trustAnchors?.[tenantId] ?? [])] };
          },
          // DEK keyring: the mock serves an empty keyring; the real-daemon
          // dom spec drives rotate/retire/rewrap end to end.
          DEKStatus: async (_tenantId: string) => {
            maybeReject("TenantBinding.DEKStatus");
            return {
              tenant_id: "system",
              algorithm: "AES-256-GCM",
              current_version: 0,
              versions: [],
            };
          },
          DEKRotate: async (_tenantId: string) => {
            maybeReject("TenantBinding.DEKRotate");
            const now = new Date().toISOString();
            return {
              tenant_id: "system",
              algorithm: "AES-256-GCM",
              current_version: 1,
              versions: [
                { version: 1, created_at: now, provider_id: "software", key_ref: "system" },
              ],
            };
          },
          DEKRetire: async (_tenantId: string, _version: number) => {
            maybeReject("TenantBinding.DEKRetire");
            throw new Error("dek: key version is current and cannot be retired; rotate first");
          },
          DEKRewrap: async (_tenantId: string, ciphertext: string, _aad: string) => {
            maybeReject("TenantBinding.DEKRewrap");
            return { ciphertext, from_version: 1, to_version: 1 };
          },
          RemoveTrustAnchor: async (tenantId: string, fingerprint: string) => {
            maybeReject("TenantBinding.RemoveTrustAnchor");
            const s = getState();
            confineToCaller(tenantId, "remove a trust anchor");
            const anchors = s.trustAnchors?.[tenantId];
            if (!anchors) throw new Error(`tenant "${tenantId}" has no trust anchors`);
            const idx = anchors.findIndex((a) => a.fingerprint === fingerprint);
            if (idx === -1) throw new Error(`trust anchor "${fingerprint}" not found`);
            anchors.splice(idx, 1);
          },
        },
        BackupBinding: {
          Create: async (req: {
            destination: string;
            compression?: string;
            encryption?: string;
            key_provider_id?: string;
            key_ref?: string;
          }) => {
            maybeReject("BackupBinding.Create");
            backupCounter += 1;
            const info = {
              id: `backup-${String(backupCounter).padStart(3, "0")}`,
              timestamp: new Date().toISOString(),
              size: 1024 * (backupCounter + 1),
              shard_count: 3,
              status: "completed",
              checksum: `deadbeef${backupCounter}`,
              destination: req.destination,
              compression: req.compression ?? "none",
              encryption: req.encryption ?? "none",
            };
            backupStore.set(info.id, info);
            return { ...info };
          },
          List: async () => {
            maybeReject("BackupBinding.List");
            return { backups: [...backupStore.values()] };
          },
          Get: async (id: string) => {
            maybeReject("BackupBinding.Get");
            const info = backupStore.get(id);
            if (!info) throw new Error(`backup "${id}" not found`);
            return { ...info };
          },
          Delete: async (id: string) => {
            maybeReject("BackupBinding.Delete");
            if (!backupStore.has(id)) throw new Error(`backup "${id}" not found`);
            backupStore.delete(id);
          },
          Restore: async (req: {
            backup_id: string;
            validate_first?: boolean;
            decryption_key_ref?: string;
          }) => {
            maybeReject("BackupBinding.Restore");
            if (!backupStore.has(req.backup_id))
              throw new Error(`backup "${req.backup_id}" not found`);
            return {
              backup_id: req.backup_id,
              shards_restored: 3,
              duration_ms: 1200,
              errors: [],
            };
          },
          Verify: async (id: string) => {
            maybeReject("BackupBinding.Verify");
            const info = backupStore.get(id);
            if (!info) throw new Error(`backup "${id}" not found`);
            return {
              valid: true,
              checksum_match: true,
              expected_checksum: info.checksum,
              actual_checksum: info.checksum,
              errors: [],
            };
          },
        },
        DaemonBinding: {
          Start: async (configPath: string) => {
            maybeReject("DaemonBinding.Start");
            daemonState.running = true;
            daemonState.pid = 12345;
            daemonState.logFile = "/tmp/qrdb.log";
            daemonState.logs = [
              `[INFO] Starting daemon with config: ${configPath}`,
              "[INFO] Daemon started successfully",
              "[INFO] Listening on :63001",
            ];
          },
          Stop: async () => {
            maybeReject("DaemonBinding.Stop");
            daemonState.running = false;
            daemonState.pid = null;
            daemonState.logs.push("[INFO] Daemon stopped");
          },
          Status: async () => {
            maybeReject("DaemonBinding.Status");
            return {
              running: daemonState.running,
              pid: daemonState.pid,
              logFile: daemonState.logFile,
            };
          },
          Restart: async (configPath: string) => {
            maybeReject("DaemonBinding.Restart");
            daemonState.running = false;
            daemonState.pid = null;
            daemonState.running = true;
            daemonState.pid = 12346;
            daemonState.logFile = "/tmp/qrdb.log";
            daemonState.logs = [
              `[INFO] Restarting daemon with config: ${configPath}`,
              "[INFO] Daemon restarted successfully",
            ];
          },
          GetLogs: async (maxLines: number) => {
            maybeReject("DaemonBinding.GetLogs");
            const lines = daemonState.logs.slice(-maxLines);
            return lines.join("\n");
          },
        },
        LockBinding: {
          Acquire: async (
            _database: string,
            req: { key: string; holder_id?: string; ttl: number; reentrant?: boolean },
          ) => {
            maybeReject("LockBinding.Acquire");
            const existing = lockStore.get(req.key);
            if (
              existing &&
              !(req.reentrant && existing.reentrant && existing.holderId === req.holder_id)
            ) {
              throw new Error(`lock "${req.key}" is held by another owner`);
            }
            lockFencingCounter += 1;
            const info = {
              key: req.key,
              fencingToken: lockFencingCounter,
              leaseId: lockFencingCounter,
              holderId: req.holder_id ?? `holder-${lockFencingCounter}`,
              reentrant: req.reentrant ?? false,
              acquireCount: existing ? existing.acquireCount + 1 : 1,
              ttl: req.ttl,
              acquiredAt: Math.floor(Date.now() / 1000),
            };
            lockStore.set(req.key, info);
            return { ...info };
          },
          TryLock: async (
            _database: string,
            req: { key: string; holder_id?: string; ttl: number; reentrant?: boolean },
          ) => {
            maybeReject("LockBinding.TryLock");
            if (lockStore.has(req.key)) {
              throw new Error(`lock "${req.key}" is already held`);
            }
            lockFencingCounter += 1;
            const info = {
              key: req.key,
              fencingToken: lockFencingCounter,
              leaseId: lockFencingCounter,
              holderId: req.holder_id ?? `holder-${lockFencingCounter}`,
              reentrant: req.reentrant ?? false,
              acquireCount: 1,
              ttl: req.ttl,
              acquiredAt: Math.floor(Date.now() / 1000),
            };
            lockStore.set(req.key, info);
            return { ...info };
          },
          Release: async (_database: string, req: { key: string; fencing_token: number }) => {
            maybeReject("LockBinding.Release");
            const existing = lockStore.get(req.key);
            if (!existing || existing.fencingToken !== req.fencing_token) {
              throw new Error(`fencing token mismatch for lock "${req.key}"`);
            }
            lockStore.delete(req.key);
          },
          Extend: async (_database: string, req: { key: string; fencing_token: number }) => {
            maybeReject("LockBinding.Extend");
            const existing = lockStore.get(req.key);
            if (!existing || existing.fencingToken !== req.fencing_token) {
              throw new Error(`fencing token mismatch for lock "${req.key}"`);
            }
            existing.acquiredAt = Math.floor(Date.now() / 1000);
            return { ...existing };
          },
          Status: async (_database: string, key: string) => {
            maybeReject("LockBinding.Status");
            const existing = lockStore.get(key);
            if (!existing) throw new Error(`lock "${key}" not found`);
            return { ...existing };
          },
          List: async (_database: string, prefix?: string) => {
            maybeReject("LockBinding.List");
            const all = [...lockStore.values()];
            const filtered = prefix ? all.filter((l) => l.key.startsWith(prefix)) : all;
            return { locks: filtered };
          },
        },
        RebalanceBinding: {
          GetShardStats: async (shardId: number) => {
            maybeReject("RebalanceBinding.GetShardStats");
            await maybeHold("RebalanceBinding.GetShardStats");
            return {
              shardId,
              keyCount: 1000,
              byteCount: 1024 * 1024,
              leaderId: 1,
              replicaCount: 3,
            };
          },
          CreatePlan: async (_req: unknown) => {
            maybeReject("RebalanceBinding.CreatePlan");
            return {
              moves: [{ shardId: 1, fromNode: "node-2", toNode: "node-1", estimatedBytes: 2048 }],
              estimatedDuration: "3.4s",
              currentImbalance: 0.42,
            };
          },
          Execute: async (plan: { moves: unknown[] }) => {
            maybeReject("RebalanceBinding.Execute");
            return {
              movesCompleted: plan.moves.length,
              movesFailed: 0,
              duration_ms: 3500,
              finalImbalance: 0.05,
            };
          },
          GetImbalanceReport: async () => {
            maybeReject("RebalanceBinding.GetImbalanceReport");
            return {
              nodes: [
                {
                  nodeId: "node-1",
                  address: "127.0.0.1:9001",
                  shardCount: 2,
                  totalKeys: 500,
                  totalBytes: 512000,
                  leaderCount: 1,
                },
                {
                  nodeId: "node-2",
                  address: "127.0.0.1:9002",
                  shardCount: 1,
                  totalKeys: 1500,
                  totalBytes: 1536000,
                  leaderCount: 2,
                },
              ],
              imbalanceScore: 0.42,
              hotspots: ["127.0.0.1:9002"],
            };
          },
        },
        CredentialBinding: {
          Submit: async (name: string, value: string) => {
            maybeReject("CredentialBinding.Submit");
            const history = credentialStore.get(name) ?? [];
            history.forEach((v) => {
              v.isCurrent = false;
            });
            history.push({
              version: history.length + 1,
              value,
              isCurrent: true,
              createdAtUnix: Math.floor(Date.now() / 1000),
            });
            credentialStore.set(name, history);
          },
          Store: async (name: string, value: string) => {
            maybeReject("CredentialBinding.Store");
            const history = credentialStore.get(name) ?? [];
            history.forEach((v) => {
              v.isCurrent = false;
            });
            history.push({
              version: history.length + 1,
              value,
              isCurrent: true,
              createdAtUnix: Math.floor(Date.now() / 1000),
            });
            credentialStore.set(name, history);
          },
          Retrieve: async (name: string) => {
            maybeReject("CredentialBinding.Retrieve");
            const history = credentialStore.get(name);
            const current = history?.find((v) => v.isCurrent);
            if (!current) throw new Error(`credential "${name}" not found`);
            return current.value;
          },
          List: async () => {
            maybeReject("CredentialBinding.List");
            return [...credentialStore.keys()].sort();
          },
          Strategy: async () => {
            maybeReject("CredentialBinding.Strategy");
            return "manual";
          },
          Delete: async (name: string) => {
            maybeReject("CredentialBinding.Delete");
            if (!credentialStore.has(name)) throw new Error(`credential "${name}" not found`);
            credentialStore.delete(name);
          },
          Rotate: async (req: {
            name: string;
            new_value: string;
            grace_period_seconds?: number;
          }) => {
            maybeReject("CredentialBinding.Rotate");
            const history = credentialStore.get(req.name);
            if (!history || history.length === 0)
              throw new Error(`credential "${req.name}" not found`);
            const previous = history.find((v) => v.isCurrent);
            const previousVersion = previous?.version ?? 0;
            if (previous) {
              previous.isCurrent = false;
              if (req.grace_period_seconds && req.grace_period_seconds > 0) {
                previous.graceUntilUnix = Math.floor(Date.now() / 1000) + req.grace_period_seconds;
              }
            }
            const newVersion = previousVersion + 1;
            history.push({
              version: newVersion,
              value: req.new_value,
              isCurrent: true,
              createdAtUnix: Math.floor(Date.now() / 1000),
            });
            return {
              name: req.name,
              previousVersion,
              newVersion,
              ...(req.grace_period_seconds
                ? { graceUntilUnix: Math.floor(Date.now() / 1000) + req.grace_period_seconds }
                : {}),
            };
          },
          ListVersions: async (name: string) => {
            maybeReject("CredentialBinding.ListVersions");
            const history = credentialStore.get(name) ?? [];
            return {
              name,
              versions: history.map((v) => ({
                version: v.version,
                isCurrent: v.isCurrent,
                createdAtUnix: v.createdAtUnix,
                ...(v.graceUntilUnix ? { graceUntilUnix: v.graceUntilUnix } : {}),
              })),
            };
          },
          RetrieveVersion: async (name: string, version: number) => {
            maybeReject("CredentialBinding.RetrieveVersion");
            const history = credentialStore.get(name) ?? [];
            const entry =
              version === 0
                ? history.find((v) => v.isCurrent)
                : history.find((v) => v.version === version);
            if (!entry) throw new Error(`credential "${name}" version ${version} not found`);
            return entry.value;
          },
          GCExpired: async (name: string) => {
            maybeReject("CredentialBinding.GCExpired");
            const history = credentialStore.get(name);
            if (!history) throw new Error(`credential "${name}" not found`);
            const now = Math.floor(Date.now() / 1000);
            const before = history.length;
            const kept = history.filter(
              (v) => v.isCurrent || !v.graceUntilUnix || v.graceUntilUnix > now,
            );
            credentialStore.set(name, kept);
            return before - kept.length;
          },
        },
        AuditBinding: {
          Query: async (f: { actor?: string; resource?: string; action?: string; outcome?: string; tenant_id?: string; limit?: number }) => {
            await maybeHold("AuditBinding.Query");
            maybeReject("AuditBinding.Query");
            const allEvents = [
              {
                timestamp: "2026-01-01T00:00:00Z",
                actor: "admin",
                resource: "barrier",
                action: "unseal",
                outcome: "success",
                requestID: "req-1",
              },
              {
                timestamp: "2026-01-02T00:00:00Z",
                actor: "alice",
                resource: "tenant:acme",
                action: "create",
                outcome: "success",
                tenantID: "acme",
                requestID: "req-2",
              },
            ];
            let events = allEvents;
            if (f?.actor) events = events.filter((e) => e.actor === f.actor);
            if (f?.resource) events = events.filter((e) => e.resource === f.resource);
            if (f?.action) events = events.filter((e) => e.action === f.action);
            if (f?.outcome) events = events.filter((e) => e.outcome.startsWith(f.outcome!));
            if (f?.tenant_id) events = events.filter((e) => e.tenantID === f.tenant_id);
            return { events, total: events.length };
          },
          // transport.AuditVerifyResult / ChainContinuityResult carry json
          // tags, so the binding answers with the REST wire keys (#1889).
          VerifyChain: async () => {
            maybeReject("AuditBinding.VerifyChain");
            return {
              verified: true,
              files: 2,
              records: 42,
              order: ["audit.log", "audit-1.log"],
              genesis: true,
              handoff: "ab12cd34",
            };
          },
          VerifyReplicatedChain: async (_tenantId: string) => {
            maybeReject("AuditBinding.VerifyReplicatedChain");
            return { verified: true, records: 17, head: 30, low: 14, genesis: false };
          },
        },
        EmbeddingBinding: {
          Embed: async (r: { texts: string[]; model?: string }) => {
            maybeReject("EmbeddingBinding.Embed");
            return {
              embeddings: r.texts.map((t, i) => [t.length / 10, -0.5, i]),
              model: r.model || "mock-embed-small",
              cached: false,
              usage: { prompt_tokens: r.texts.length, total_tokens: r.texts.length },
            };
          },
          BatchEmbed: async (r: { texts: string[]; model?: string }) => {
            maybeReject("EmbeddingBinding.BatchEmbed");
            return {
              embeddings: r.texts.map((t, i) => [t.length / 10, -0.5, i]),
              model: r.model || "mock-embed-small",
              usage: { prompt_tokens: r.texts.length, total_tokens: r.texts.length },
            };
          },
          ListModels: async (_provider: string) => {
            maybeReject("EmbeddingBinding.ListModels");
            return {
              models: [
                { name: "mock-embed-small", dimensions: 3, max_tokens: 512 },
                { name: "mock-embed-large", dimensions: 3, max_tokens: 2048 },
              ],
            };
          },
        },
        VlogBinding: (() => {
          // Every VlogBinding method takes the database first; logs are
          // kept per database, as the registry scopes them.
          const dbs = new Map<string, Map<string, string[]>>();
          const logsOf = (db: string) => {
            const name = db === "system" ? "" : db;
            let m = dbs.get(name);
            if (!m) {
              m = new Map<string, string[]>();
              dbs.set(name, m);
            }
            return m;
          };
          const key = { version: 1, public_key: "cGs=" };
          return {
            Create: async (db: string, r: { log: string }) => {
              maybeReject("VlogBinding.Create");
              logsOf(db).set(r.log, []);
              return { tenant_id: "acme", database: db || "default", log: r.log, key };
            },
            List: async (db: string) => {
              maybeReject("VlogBinding.List");
              return { logs: [...logsOf(db).keys()] };
            },
            Append: async (db: string, r: { log: string; entries: string[] }) => {
              const logs = logsOf(db);
              const l = logs.get(r.log) ?? [];
              const first_index = l.length;
              l.push(...r.entries);
              logs.set(r.log, l);
              return { first_index, count: r.entries.length };
            },
            Get: async (db: string, r: { log: string; from?: number; limit?: number }) => {
              const from = r.from ?? 0;
              const l = (logsOf(db).get(r.log) ?? []).slice(
                from,
                r.limit ? from + r.limit : undefined,
              );
              return { entries: l.map((body, i) => ({ index: from + i, body })) };
            },
            ProveInclusion: async (_db: string, r: { index: number; size: number }) => {
              maybeReject("VlogBinding.ProveInclusion");
              return { index: r.index, size: r.size, hashes: [] };
            },
            ProveConsistency: async (_db: string, r: { size1: number; size2: number }) => ({
              size1: r.size1,
              size2: r.size2,
              hashes: [],
            }),
            Head: async (db: string, r: { log: string }) => ({
              size: (logsOf(db).get(r.log) ?? []).length,
              root: "",
              bodies_from: 0,
              checkpoint_size: 0,
            }),
            SignHead: async (db: string, r: { log: string }) => ({
              head: {
                size: (logsOf(db).get(r.log) ?? []).length,
                root: "",
                key_version: 1,
                signature_type: "ed25519",
                signature: "",
              },
              checkpoint: "",
            }),
            RotateKey: async () => ({ key: { version: 2, public_key: "cGsy" } }),
            ExpireBodies: async (_db: string, r: { cutoff: number }) => ({ expired: r.cutoff }),
          };
        })(),
      },
    };
  }, state);
}

/**
 * Extended test fixture that pre-injects Wails mock bindings.
 * Tests can override the initial mock state by passing it to the fixture.
 */
export const test = base.extend<{
  mockState: MockState;
}>({
  mockState: [defaultMockState, { option: true }],
  page: async ({ page, mockState }, use) => {
    // Auto-inject mock bindings before every test
    await injectWailsMock(page, mockState);
    await use(page);
  },
});

export { expect } from "@playwright/test";

/**
 * Helper to update the mock state at runtime (after page load).
 */
export async function updateMockState(page: Page, update: Partial<MockState>): Promise<void> {
  await page.evaluate((u: Partial<MockState>) => {
    const w = window as unknown as Record<string, unknown>;
    const current = w.__QRDB_MOCK_STATE__ as Record<string, unknown>;
    if (current) {
      Object.assign(current, u);
    }
  }, update);
}

/**
 * Helper to inject an error for a specific binding method.
 */
export async function injectError(page: Page, method: string, message: string): Promise<void> {
  await page.evaluate(
    ({ m, msg }: { m: string; msg: string }) => {
      const w = window as unknown as Record<string, unknown>;
      const state = w.__QRDB_MOCK_STATE__ as {
        errors: Record<string, string>;
      };
      state.errors[m] = msg;
    },
    { m: method, msg: message },
  );
}

/**
 * Holds every call of a binding method in flight until releaseCall.
 */
export async function holdCall(page: Page, method: string): Promise<void> {
  await page.evaluate((m: string) => {
    const w = window as unknown as {
      __QRDB_MOCK_HOLDS__?: Record<
        string,
        { calls: number; gate: Promise<void>; open: () => void }
      >;
    };
    let open = (): void => {};
    const gate = new Promise<void>((resolve) => {
      open = resolve;
    });
    w.__QRDB_MOCK_HOLDS__ = { ...(w.__QRDB_MOCK_HOLDS__ ?? {}), [m]: { calls: 0, gate, open } };
  }, method);
}

/**
 * Returns how many calls of a held binding method have arrived so far.
 */
export async function heldCallCount(page: Page, method: string): Promise<number> {
  return page.evaluate((m: string) => {
    const w = window as unknown as {
      __QRDB_MOCK_HOLDS__?: Record<string, { calls: number }>;
    };
    return w.__QRDB_MOCK_HOLDS__?.[m]?.calls ?? 0;
  }, method);
}

/**
 * Returns every MVCCBinding call so far with the database it was scoped to.
 */
export async function mvccCalls(page: Page): Promise<Array<{ method: string; database: string }>> {
  return page.evaluate(() => {
    const w = window as unknown as {
      __QRDB_MOCK_MVCC_CALLS__?: Array<{ method: string; database: string }>;
    };
    return [...(w.__QRDB_MOCK_MVCC_CALLS__ ?? [])];
  });
}

/**
 * Releases the calls holdCall kept in flight and returns how many arrived.
 */
export async function releaseCall(page: Page, method: string): Promise<number> {
  return page.evaluate((m: string) => {
    const w = window as unknown as {
      __QRDB_MOCK_HOLDS__?: Record<string, { calls: number; open: () => void }>;
    };
    const hold = w.__QRDB_MOCK_HOLDS__?.[m];
    if (hold === undefined) return 0;
    delete w.__QRDB_MOCK_HOLDS__![m];
    hold.open();
    return hold.calls;
  }, method);
}

/**
 * Helper to clear an injected error.
 */
export async function clearError(page: Page, method: string): Promise<void> {
  await page.evaluate((m: string) => {
    const w = window as unknown as Record<string, unknown>;
    const state = w.__QRDB_MOCK_STATE__ as {
      errors: Record<string, string>;
    };
    delete state.errors[m];
  }, method);
}

/**
 * Waits for the main app to finish loading after a second-launch (already
 * configured) scenario. With secondLaunchEmbeddedState the app auto-connects
 * to "Local Database" and navigates to the Dashboard, so we wait for the
 * Dashboard breadcrumb rather than the old "Select a Database" heading.
 */
export async function waitForAppReady(page: Page, timeout = 10_000): Promise<void> {
  await page.locator(".breadcrumbs").getByText("Home").waitFor({
    state: "visible",
    timeout,
  });
}

/**
 * Navigates to the root URL and waits for the app to be ready.
 * Use this in place of the old pattern:
 *   await page.goto("/");
 *   await expect(page.getByRole("heading", { name: "Select a Database" })).toBeVisible(...)
 */
export async function gotoAndWaitForApp(page: Page, timeout = 10_000): Promise<void> {
  await page.goto("/");
  await waitForAppReady(page, timeout);
}

/**
 * Opens the Create Database wizard by clicking "New Database" in the sidebar.
 * The sidebar Databases section is always open, so the button is directly
 * accessible after the app loads.
 */
export async function openDatabaseWizard(page: Page, timeout = 10_000): Promise<void> {
  await page.locator("aside").getByText("New Database").click();
  await page.getByRole("heading", { name: "Database Name & Engine" }).waitFor({
    state: "visible",
    timeout,
  });
}
