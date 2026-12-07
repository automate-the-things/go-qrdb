<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.

<<<<<<< HEAD
<!--
  DatabaseSettingsForms renders the per-database settings forms: SQL
  concurrency (database.updateSQL), scheduled compaction
  (database.updateCompaction) and Raft consensus (database.updateRaft).
  Each form validates its
  input, saves through the SDK call of the same name, and shows an inline
  success or error state. The encryption barrier is shown read-only: the
  server fixes it at creation, and an M-of-N change is a quorum rekey.
  The `sections` prop picks which forms render: the admin detail view shows
  all four, the user settings view only the database-scoped tuning.
-->
<script lang="ts">
  import type {
    Client,
    CompactionMode,
    DatabaseCompactionConfig,
    DatabaseInfo,
    DatabaseRaftConfig,
    SQLConcurrency,
  } from "@qrdb/sdk";
  import { showToast } from "../../stores/toast.svelte.ts";

  export type SettingsSection = "sql" | "compaction" | "raft" | "barrier";
=======
  DatabaseSettingsForms.svelte
  ============================
  A database's settings sections: SQL concurrency (database.updateSQL),
  scheduled compaction (database.updateCompaction), Raft consensus
  (database.updateRaft), the encryption barrier (read-only: fixed at
  creation) and the remote connection (database.updateConnection). Each
  section validates its input, saves through the SDK call of the same name
  and shows the outcome inline. `sections` picks which render: the admin
  detail page shows all five, the user settings view the database tuning.
-->
<script lang="ts" module>
  export type SettingsSection = "sql" | "compaction" | "raft" | "barrier" | "connection";
</script>

<script lang="ts">
  import type { Client, DatabaseInfo } from "@qrdb/sdk";
  import DatabaseBarrierSettings from "./DatabaseBarrierSettings.svelte";
  import DatabaseCompactionSettings from "./DatabaseCompactionSettings.svelte";
  import DatabaseConnectionSettings from "./DatabaseConnectionSettings.svelte";
  import DatabaseRaftSettings from "./DatabaseRaftSettings.svelte";
  import DatabaseSQLSettings from "./DatabaseSQLSettings.svelte";
>>>>>>> origin/main

  let {
    client,
    database,
    sections,
    onUpdated,
  }: {
    client: Client;
    database: DatabaseInfo;
    sections: readonly SettingsSection[];
    onUpdated: (db: DatabaseInfo) => void;
  } = $props();
<<<<<<< HEAD

  // ---------------------------------------------------------------------------
  // Validation helpers
  // ---------------------------------------------------------------------------

  /** A Go duration string: one or more number+unit terms, e.g. "1h30m". */
  const DURATION_PATTERN = /^(\d+(\.\d+)?(ns|us|µs|ms|s|m|h))+$/;
  const DURATION_TERM = /(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h)/g;
  const UNIT_SECONDS: Record<string, number> = {
    ns: 1e-9,
    us: 1e-6,
    "µs": 1e-6,
    ms: 1e-3,
    s: 1,
    m: 60,
    h: 3600,
  };

  /** Seconds in a Go duration string, or null when it does not parse. */
  function durationSeconds(text: string): number | null {
    if (!DURATION_PATTERN.test(text)) return null;
    let total = 0;
    for (const m of text.matchAll(DURATION_TERM)) {
      total += Number(m[1]) * (UNIT_SECONDS[m[2] ?? ""] ?? 0);
    }
    return total;
  }

  /** A host:port (or [ipv6]:port) address with a port in 1..65535. */
  function isHostPort(text: string): boolean {
    const m = /^(\[[0-9a-fA-F:.]+\]|[^\s:[\]]+):(\d{1,5})$/.exec(text);
    if (m === null) return false;
    const port = Number(m[2]);
    return port >= 1 && port <= 65535;
  }

  /** Whether a number input holds a whole number of at least `min`. */
  function isIntAtLeast(v: number | null | undefined, min: number): v is number {
    return typeof v === "number" && Number.isInteger(v) && v >= min;
  }

  /** Whether a number input is empty. */
  function isBlank(v: number | null | undefined): boolean {
    return v === null || v === undefined || (typeof v === "number" && Number.isNaN(v));
  }

  /** Splits a peers list on commas, whitespace and newlines. */
  function splitList(text: string): string[] {
    return text
      .split(/[\s,]+/)
      .map((p) => p.trim())
      .filter((p) => p.length > 0);
  }

  function errorMessage(err: unknown, fallback: string): string {
    return err instanceof Error ? err.message : fallback;
  }

  // ---------------------------------------------------------------------------
  // Form state, loaded from the database whenever it changes identity
  // ---------------------------------------------------------------------------

  type Outcome = { kind: "success" | "error"; message: string } | null;

  // SQL
  let sqlConcurrency: "" | SQLConcurrency = $state("");
  let sqlSaving = $state(false);
  let sqlOutcome: Outcome = $state(null);

  // Compaction
  let compactionMode: CompactionMode = $state("off");
  let compactionRevisions: number | null = $state(null);
  let compactionPeriod: string = $state("");
  let compactionSaving = $state(false);
  let compactionOutcome: Outcome = $state(null);

  // Raft
  let raftClusterMode: string = $state("none");
  let raftReplicaId: number | null = $state(null);
  let raftAddress: string = $state("");
  let raftPeers: string = $state("");
  let raftLocalNodeCount: number | null = $state(null);
  let raftDiscovery: string = $state("");
  // Fields of a discovery method the database has no block for yet: asked
  // for only when the operator picks such a method. A method whose block
  // the database already holds keeps that block (and its stored secret).
  let discStaticPeers: string = $state("");
  let discSecret: string = $state("");
  let discMulticastGroup: string = $state("");
  let discDnsDomain: string = $state("");
  let discDnsService: string = $state("");
  let discTokenEndpoint: string = $state("");
  let discToken: string = $state("");
  let discTokenClusterSize: number | null = $state(null);
  let raftSaving = $state(false);
  let raftOutcome: Outcome = $state(null);

  // Barrier: fixed at database creation, so shown as the server holds it.
  // The backend refuses enabling, disabling, a strategy change and a
  // Shamir M-of-N change (BarrierMigrationNotSupportedError); an M-of-N
  // change is a quorum rekey, run from the Share Holders panel.
  let barrierEnabled = $derived(database.barrier?.enabled ?? false);
  let barrierMode = $derived(database.barrier?.mode || "passphrase");

  /** Copies a database's current settings into the form fields. */
  function loadForms(db: DatabaseInfo): void {
    sqlConcurrency = db.sql?.concurrency ?? "";
    compactionMode = db.compaction?.mode ?? "off";
    compactionRevisions = db.compaction?.retainRevisions ?? null;
    compactionPeriod = db.compaction?.retainPeriod ?? "";
    raftClusterMode = db.raft?.clusterMode || "none";
    raftReplicaId = db.raft?.replicaId ?? null;
    raftAddress = db.raft?.raftAddress ?? "";
    raftPeers = (db.raft?.peers ?? []).join("\n");
    raftLocalNodeCount = db.raft?.localNodeCount ?? null;
    raftDiscovery = db.raft?.discovery ?? "";
    discStaticPeers = discSecret = discMulticastGroup = discDnsDomain = discDnsService = "";
    discTokenEndpoint = discToken = "";
    discTokenClusterSize = null;
    sqlOutcome = compactionOutcome = raftOutcome = null;
  }

  // Plain (non-reactive) marker: reload the fields only when the database
  // switches, not on every snapshot a save returns.
  let loadedFor: string | null = null;
  $effect(() => {
    if (database.name !== loadedFor) {
      loadedFor = database.name;
      loadForms(database);
    }
  });

  // ---------------------------------------------------------------------------
  // Validation
  // ---------------------------------------------------------------------------

  let compactionError = $derived.by((): string => {
    if (compactionMode === "revision" && !isIntAtLeast(compactionRevisions, 1)) {
      return "Revisions to keep must be a whole number of at least 1.";
    }
    if (compactionMode === "period") {
      const secs = durationSeconds(compactionPeriod.trim());
      if (secs === null) return 'Retention period must be a duration such as "24h" or "90m".';
      if (secs < 1) return "Retention period must be at least 1s.";
    }
    return "";
  });

  let raftError = $derived.by((): string => {
    if (!isBlank(raftReplicaId) && !isIntAtLeast(raftReplicaId, 1)) {
      return "Replica ID must be a whole number of at least 1.";
    }
    const addr = raftAddress.trim();
    if (raftClusterMode === "distributed" && addr === "") {
      return "A distributed cluster needs a Raft address.";
    }
    if (addr !== "" && !isHostPort(addr)) {
      return "Raft address must be host:port.";
    }
    const badPeer = splitList(raftPeers).find((p) => !isHostPort(p));
    if (badPeer !== undefined) return `Peer "${badPeer}" must be host:port.`;
    if (!isBlank(raftLocalNodeCount) && !isIntAtLeast(raftLocalNodeCount, 1)) {
      return "Local node count must be a whole number of at least 1.";
    }
    switch (newDiscoveryMethod) {
      case "static": {
        const peers = splitList(discStaticPeers);
        if (peers.length === 0) return "Static discovery needs at least one peer.";
        const bad = peers.find((p) => !isHostPort(p));
        if (bad !== undefined) return `Static peer "${bad}" must be host:port.`;
        break;
      }
      case "multicast":
        if (discSecret.trim() === "") return "Multicast discovery needs a shared secret.";
        if (discMulticastGroup.trim() !== "" && !isHostPort(discMulticastGroup.trim())) {
          return "Multicast group must be host:port.";
        }
        break;
      case "dns":
        if (discDnsDomain.trim() === "") return "DNS discovery needs a domain.";
        break;
      case "token":
        if (discTokenEndpoint.trim() === "") return "Token discovery needs an endpoint.";
        if (discToken.trim() === "") return "Token discovery needs a token.";
        if (!isIntAtLeast(discTokenClusterSize, 1)) {
          return "Cluster size must be a whole number of at least 1.";
        }
        break;
    }
    return "";
  });

  type DiscoveryKey = "static" | "multicast" | "dns" | "token";

  /**
   * The discovery method the operator picked that the database holds no
   * block for, so the form must collect that block; "" when the pick is
   * none or a method the current configuration already carries.
   */
  let newDiscoveryMethod = $derived.by((): "" | DiscoveryKey => {
    if (raftDiscovery !== "static" && raftDiscovery !== "multicast" && raftDiscovery !== "dns" && raftDiscovery !== "token") {
      return "";
    }
    return database.raft?.[raftDiscovery] === undefined ? raftDiscovery : "";
  });

  /** The discovery block built from the form for a newly picked method. */
  function newDiscoveryBlock(): Partial<DatabaseRaftConfig> {
    switch (newDiscoveryMethod) {
      case "static":
        return {
          static: {
            peers: splitList(discStaticPeers),
            ...(discSecret.trim() === "" ? {} : { sharedSecret: discSecret.trim() }),
          },
        };
      case "multicast":
        return {
          multicast: {
            sharedSecret: discSecret.trim(),
            ...(discMulticastGroup.trim() === "" ? {} : { multicastGroup: discMulticastGroup.trim() }),
          },
        };
      case "dns":
        return {
          dns: {
            domain: discDnsDomain.trim(),
            ...(discDnsService.trim() === "" ? {} : { service: discDnsService.trim() }),
          },
        };
      case "token":
        return {
          token: {
            endpoint: discTokenEndpoint.trim(),
            token: discToken.trim(),
            clusterSize: discTokenClusterSize as number,
          },
        };
      default:
        return {};
    }
  }

  // ---------------------------------------------------------------------------
  // Save actions
  // ---------------------------------------------------------------------------

  async function saveSQL(): Promise<void> {
    sqlOutcome = null;
    try {
      sqlSaving = true;
      const db = sqlConcurrency === ""
        ? await client.database.updateSQL(database.name)
        : await client.database.updateSQL(database.name, { concurrency: sqlConcurrency });
      onUpdated(db);
      sqlOutcome = { kind: "success", message: "SQL settings saved." };
      showToast("success", "SQL settings saved");
    } catch (err: unknown) {
      const msg = errorMessage(err, "Failed to update SQL settings");
      sqlOutcome = { kind: "error", message: msg };
      showToast("error", msg);
    } finally {
      sqlSaving = false;
    }
  }

  async function saveCompaction(): Promise<void> {
    if (compactionError !== "") return;
    compactionOutcome = null;
    let policy: DatabaseCompactionConfig | undefined;
    if (compactionMode === "revision") {
      policy = { mode: "revision", retainRevisions: compactionRevisions as number };
    } else if (compactionMode === "period") {
      policy = { mode: "period", retainPeriod: compactionPeriod.trim() };
    }
    try {
      compactionSaving = true;
      const db = policy === undefined
        ? await client.database.updateCompaction(database.name)
        : await client.database.updateCompaction(database.name, policy);
      onUpdated(db);
      compactionOutcome = { kind: "success", message: "Compaction policy saved." };
      showToast("success", "Compaction policy saved");
    } catch (err: unknown) {
      const msg = errorMessage(err, "Failed to update compaction policy");
      compactionOutcome = { kind: "error", message: msg };
      showToast("error", msg);
    } finally {
      compactionSaving = false;
    }
  }

  async function saveRaft(): Promise<void> {
    if (raftError !== "") return;
    raftOutcome = null;
    const peers = splitList(raftPeers);
    // The server replaces the whole Raft configuration and drops any
    // discovery block (with its secret) a request leaves out, so start from
    // the current configuration and overwrite only the fields this form
    // edits: unedited blocks pass through as they are.
    const {
      replicaId: _replicaId,
      raftAddress: _raftAddress,
      peers: _peers,
      localNodeCount: _localNodeCount,
      discovery: _discovery,
      ...unedited
    } = database.raft ?? { clusterMode: "" };
    const raft: DatabaseRaftConfig = {
      ...unedited,
      ...newDiscoveryBlock(),
      clusterMode: raftClusterMode,
      ...(isBlank(raftReplicaId) ? {} : { replicaId: raftReplicaId as number }),
      ...(raftAddress.trim() === "" ? {} : { raftAddress: raftAddress.trim() }),
      ...(peers.length === 0 ? {} : { peers }),
      ...(isBlank(raftLocalNodeCount) ? {} : { localNodeCount: raftLocalNodeCount as number }),
      ...(raftDiscovery === "" ? {} : { discovery: raftDiscovery }),
    };
    try {
      raftSaving = true;
      onUpdated(await client.database.updateRaft(database.name, raft));
      raftOutcome = { kind: "success", message: "Raft configuration saved." };
      showToast("success", "Raft configuration saved");
    } catch (err: unknown) {
      const msg = errorMessage(err, "Failed to update Raft configuration");
      raftOutcome = { kind: "error", message: msg };
      showToast("error", msg);
    } finally {
      raftSaving = false;
    }
  }

  function submit(handler: () => Promise<void>): (e: SubmitEvent) => void {
    return (e: SubmitEvent) => {
      e.preventDefault();
      void handler();
    };
  }
=======
>>>>>>> origin/main
</script>

{#if sections.includes("sql")}
  <DatabaseSQLSettings {client} {database} {onUpdated} />
{/if}
{#if sections.includes("compaction")}
  <DatabaseCompactionSettings {client} {database} {onUpdated} />
{/if}
{#if sections.includes("raft")}
  <DatabaseRaftSettings {client} {database} {onUpdated} />
{/if}
{#if sections.includes("barrier")}
  <DatabaseBarrierSettings {database} />
{/if}
<<<<<<< HEAD
=======
{#if sections.includes("connection")}
  <DatabaseConnectionSettings {client} {database} {onUpdated} />
{/if}
>>>>>>> origin/main
