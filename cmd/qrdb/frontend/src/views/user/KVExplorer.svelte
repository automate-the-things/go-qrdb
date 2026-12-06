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
-->
<script lang="ts" module>
  /** Reports whether err is the server's 501 Not Implemented answer. */
  function isNotImplemented(err: unknown): boolean {
    if (typeof err !== "object" || err === null) return false;
    const e = err as { statusCode?: unknown; status?: unknown; message?: unknown };
    if (e.statusCode === 501 || e.status === 501) return true;
    const msg = typeof e.message === "string" ? e.message : "";
    return /\b501\b|not implemented|unimplemented/i.test(msg);
  }
</script>

<script lang="ts">
  import type {
    Client,
    KVReadConsistency,
    KVWriteMode,
    MVCCKeyValue,
    RestoreRevisionRequest,
    RestoreRevisionResult,
  } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import type { Column, RowClickEvent } from "../../components/core/DataTable/types.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { withRetry } from "../../lib/retry.ts";
  import { rangeBoundsForPrefix } from "../../lib/kvRange.ts";
  import { revisionSupportCache, type RevisionSupportScope } from "../../lib/revisionSupportCache.ts";
  import PageHeader from "../../components/PageHeader.svelte";
  import ConfirmModal from "../../components/ConfirmModal.svelte";
  import { CrudTable } from "../../components/core/CrudTable";
  import SlidePanel from "../../components/core/SlidePanel.svelte";
  import FormModal from "../../components/FormModal.svelte";
  import {
    Trash2,
    RefreshCw,
    Pencil,
    Search,
    History,
    Clock,
    AlertTriangle,
    RotateCcw,
    ArrowLeftRight,
  } from "@lucide/svelte";

  /**
   * revisionScope names the database this explorer reads (connection
   * profile, tenant, database) and revisionFingerprint identifies its store,
   * so a database recreated under the same name is asked again. Revision
   * support is remembered in the shared revisionSupportCache.
   */
  let {
    client,
    revisionScope,
    revisionFingerprint,
  }: { client: Client; revisionScope: RevisionSupportScope; revisionFingerprint: string } = $props();

  // Set from the shared cache when the scope changes and when a probe of
  // this scope's store answers 501 (the cache itself is not reactive).
  let revisionsUnsupported: boolean = $state(false);

  /** Reports whether the cache knows scope's store (as fingerprinted) keeps no revisions. */
  function cachedUnsupported(scope: RevisionSupportScope, fingerprint: string): boolean {
    return scope.database !== "" && revisionSupportCache.isUnsupported(scope, fingerprint);
  }

  // ---------------------------------------------------------------------------
  // Types
  // ---------------------------------------------------------------------------

  interface KVEntry {
    key: string;
    value: string;
  }

  type RestoreScopeType = "prefix" | "keys";
  type RestorePhase = "form" | "preview" | "result";

  // ---------------------------------------------------------------------------
  // State
  // ---------------------------------------------------------------------------

  let entries: KVEntry[] = $state([]);
  let loading: boolean = $state(false);
  let prefixFilter: string = $state("");

  // Create/Edit SlidePanel
  let showCreatePanel: boolean = $state(false);
  let editMode: boolean = $state(false);
  let modalKey: string = $state("");
  let modalValue: string = $state("");
  let modalLoading: boolean = $state(false);

  // Single-entry delete confirmation
  let deleteTarget: string | null = $state(null);

  // Detail panel
  let selectedEntry: KVEntry | null = $state(null);

  // Selected entry's MVCC metadata (mvcc.getRevision) and the point-in-time
  // "value at revision" lookup (mvcc.getAtRevision).
  let entryMeta: MVCCKeyValue | null = $state(null);
  let entryMetaError: string = $state("");
  let atRevisionInput: string = $state("");
  let atRevisionResult: MVCCKeyValue | null = $state(null);
  let atRevisionError: string = $state("");
  let atRevisionBusy: boolean = $state(false);

  // Store-wide revision (mvcc.currentRevision) and compaction (mvcc.compact).
  let currentRevision: number | null = $state(null);
  let compactRevisionInput: string = $state("");
  let compactTarget: number | null = $state(null);
  // Scope generation and store revision the pending compaction confirmation
  // was opened for; confirmCompact refuses once either no longer holds.
  let compactGeneration = 0;
  let compactBaseRevision: number | null = null;

  // Optional lease for a save (mvcc.putWithLease); blank saves through kv.put.
  let modalLeaseId: string = $state("");
  // True when the edited key's lease could not be read: a blank lease is
  // then "unknown", not "none", and the form says so before a save that
  // would release a binding.
  let modalLeaseUnknown: boolean = $state(false);

  // The selected entry's metadata (and so its lease) is still in flight.
  // Edit waits for it so the form never snapshots a lease it has not read.
  const entryMetaPending: boolean = $derived(
    selectedEntry !== null && entryMeta === null && entryMetaError === "",
  );

  // Write mode of a save (kv.put ?write_mode=); "sync" is the server default
  // and is not sent. Put-if-absent (create only) stores only a missing key.
  let modalWriteMode: KVWriteMode = $state("sync");
  let modalIfAbsent: boolean = $state(false);

  // Consistency of single-key reads (Go to key, opening a key, Re-read);
  // "linearizable" is the server default and is not sent.
  let readConsistency: KVReadConsistency = $state("linearizable");

  // Compare-and-swap form (kv.compareAndSwap) for the selected key.
  let showCasModal: boolean = $state(false);
  let casKey: string = $state("");
  let casExpected: string = $state("");
  let casNext: string = $state("");
  let casLoading: boolean = $state(false);

  const writeModeOptions: { value: KVWriteMode; label: string }[] = [
    { value: "sync", label: "Sync (committed through consensus)" },
    { value: "wal_durable", label: "WAL durable (local WAL only)" },
    { value: "batched", label: "Batched (amortised consensus)" },
  ];

  const readConsistencyOptions: { value: KVReadConsistency; label: string }[] = [
    { value: "strong", label: "Strong" },
    { value: "linearizable", label: "Linearizable" },
    { value: "eventual", label: "Eventual (may be stale)" },
  ];

  // "Go to key" (one kv.get at the chosen consistency) and the keys-only listing (kv.list).
  let gotoKeyInput: string = $state("");
  let keysOnly: boolean = $state(false);

  // As-of (historical) browse. asOfRevision is the revision currently being
  // viewed; null means "live". Set independently of the input text so a
  // typo mid-edit doesn't change what's displayed until "View" is clicked.
  let asOfRevisionInput: string = $state("");
  let asOfRevision: number | null = $state(null);

  // Restore workflow: a single modal that walks form -> preview -> result,
  // per the "always preview before applying" requirement.
  let showRestoreModal: boolean = $state(false);
  let restorePhase: RestorePhase = $state("form");
  let restoreRevisionInput: string = $state("");
  let restoreScopeType: RestoreScopeType = $state("prefix");
  let restoreScopePrefix: string = $state("");
  let restoreScopeKeysText: string = $state("");
  let restoreForce: boolean = $state(false);
  let restoreBusy: boolean = $state(false);
  let restorePlan: RestoreRevisionResult | null = $state(null);
  let restoreOutcome: RestoreRevisionResult | null = $state(null);
  let restoreRequestBase: RestoreRevisionRequest | null = $state(null);

  // ---------------------------------------------------------------------------
  // Column Definitions
  // ---------------------------------------------------------------------------

  const browseColumns: Column<KVEntry>[] = [
    {
      id: "key",
      header: "Key",
      accessor: "key",
      sortable: true,
      filterable: true,
      filterType: "text",
      width: "45%",
    },
    {
      id: "value",
      header: "Value",
      accessor: "value",
      sortable: false,
      filterable: true,
      filterType: "text",
      width: "55%",
    },
  ];

  // ---------------------------------------------------------------------------
  // Derived
  // ---------------------------------------------------------------------------

  const isHistorical = $derived(asOfRevision !== null);

  // Keys-only listing has no values, so the Value column is dropped.
  const visibleColumns = $derived(
    keysOnly && asOfRevision === null ? browseColumns.filter((c) => c.id === "key") : browseColumns,
  );

  const restoreModalTitle = $derived(
    restorePhase === "form"
      ? "Restore to Revision"
      : restorePhase === "preview"
        ? "Confirm Restore Plan"
        : "Restore Result",
  );

  const restoreModalSubmitLabel = $derived.by((): string => {
    if (restorePhase === "form") return "Preview";
    if (restorePhase === "preview") return "Confirm & Apply";
    const outcome: RestoreRevisionResult | null = restoreOutcome;
    return outcome !== null && outcome.conflicted > 0 ? "Retry with Force" : "Close";
  });

  // ---------------------------------------------------------------------------
  // Live / historical browse
  // ---------------------------------------------------------------------------

  // Counts listings started, so only the newest clears the loading flag.
  let loadSeq = 0;

  async function loadEntries(): Promise<void> {
    // The explorer stays mounted across database switches: a listing is
    // bound to the client and scope generation it started in, and its
    // answer (or error) is dropped if the database changed meanwhile, so
    // one database's keys never show (or get bulk-deleted) under another.
    const gen = scopeGeneration;
    const listClient = client;
    const seq = ++loadSeq;
    loading = true;
    try {
      let next: KVEntry[];
      if (asOfRevision !== null) {
        const { start, end } = rangeBoundsForPrefix(prefixFilter);
        const resp = await withRetry(() =>
          listClient.mvcc.range(start, end, { revision: asOfRevision as number }),
        );
        next = resp.kvs.map((kv) => ({ key: kv.key, value: kv.value }));
      } else if (keysOnly) {
        // Keys only: kv.list returns names without values; a row's value is
        // fetched with kv.get when it is opened.
        const keys = await withRetry(() => listClient.kv.list(prefixFilter));
        next = [...keys].sort().map((key) => ({ key, value: "" }));
      } else {
        // Use scan() so we get keys+values in one round trip instead of N+1.
        const map = await withRetry(() => listClient.kv.scan(prefixFilter));
        next = [];
        for (const key of Object.keys(map).sort()) {
          next.push({ key, value: map[key] ?? "" });
        }
      }
      // A newer listing (another database, or the same one with other
      // options) supersedes this one: its answer and its error are dropped.
      if (!isCurrentScope(gen) || seq !== loadSeq) return;
      entries = next;
    } catch (err: unknown) {
      if (!isCurrentScope(gen) || seq !== loadSeq) return;
      showToast("error", err instanceof Error ? err.message : String(err));
      entries = [];
    } finally {
      // Only the newest load clears the spinner; a stale one leaves it to
      // the load that replaced it.
      if (seq === loadSeq) loading = false;
    }
    await refreshCurrentRevision();
  }

  /**
   * Reads the store-wide revision. A store without revisions answers 501:
   * that answer is remembered for the database, so later opens do not ask
   * again, and the revision controls show why they are unavailable.
   */
  async function refreshCurrentRevision(): Promise<void> {
    // The explorer stays mounted across database switches: the probe is
    // bound to the client and scope it started for, and its answer is
    // shown only if the user is still on that database.
    const gen = scopeGeneration;
    const probeClient = client;
    const probeScope = revisionScope;
    const probeFingerprint = revisionFingerprint;
    if (revisionsUnsupported) {
      currentRevision = null;
      return;
    }
    // Loads of one database that overlap share one request instead of
    // each asking; another database asks for itself.
    let probe = revisionProbes.get(probeClient);
    if (probe === undefined) {
      probe = probeCurrentRevision(probeClient, probeScope, probeFingerprint).finally(() => {
        revisionProbes.delete(probeClient);
      });
      revisionProbes.set(probeClient, probe);
    }
    const revision = await probe;
    if (client !== probeClient || !isCurrentScope(gen)) return;
    currentRevision = revision;
    revisionsUnsupported = cachedUnsupported(probeScope, probeFingerprint);
  }

  const revisionProbes = new Map<Client, Promise<number | null>>();

  /**
   * Reads probeClient's current revision; null when it has none. A 501 is
   * remembered for probeScope, the database the probe was sent to, under
   * the fingerprint of the store it reached.
   */
  async function probeCurrentRevision(
    probeClient: Client,
    probeScope: RevisionSupportScope,
    probeFingerprint: string,
  ): Promise<number | null> {
    try {
      return await probeClient.mvcc.currentRevision();
    } catch (err: unknown) {
      if (isNotImplemented(err) && probeScope.database !== "") {
        revisionSupportCache.rememberUnsupported(probeScope, probeFingerprint);
      }
      return null;
    }
  }

  /** Asks for confirmation before compacting history up to the entered revision. */
  function requestCompact(): void {
    const revision = Number(compactRevisionInput);
    if (!Number.isInteger(revision) || revision <= 0) {
      showToast("warning", "Enter a positive revision to compact to.");
      return;
    }
    if (currentRevision !== null && revision > currentRevision) {
      showToast("warning", `Revision ${revision} is beyond the current revision ${currentRevision}.`);
      return;
    }
    compactTarget = revision;
    compactGeneration = scopeGeneration;
    compactBaseRevision = currentRevision;
  }

  async function confirmCompact(): Promise<void> {
    if (compactTarget === null) return;
    const revision = compactTarget;
    compactTarget = null;
    // The confirmation was opened for one database: if the user switched
    // databases (or the store's revision went backwards, a recreated store)
    // since, compacting now would apply that database's revision to another.
    if (
      !isCurrentScope(compactGeneration) ||
      (compactBaseRevision !== null && currentRevision !== null && currentRevision < compactBaseRevision)
    ) {
      showToast("warning", "The database changed since compaction was requested; nothing was compacted.");
      return;
    }
    try {
      await client.mvcc.compact(revision);
      showToast("success", `Compacted history to revision ${revision}`);
      compactRevisionInput = "";
      await refreshCurrentRevision();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    }
  }

  // The explorer stays mounted across database switches. Every per-key read
  // captures the generation it started in; a database switch bumps it, so
  // an answer from the previous database is dropped instead of being shown
  // (or edited) against the new one.
  let scopeGeneration = 0;

  // The entries table is keyed on this value: a database switch remounts it,
  // so its row selection (kept inside CrudTable) cannot outlive the database
  // it was made in.
  let tableScope: number = $state(0);

  /** Reports whether a read started in generation gen is still current. */
  function isCurrentScope(gen: number): boolean {
    return gen === scopeGeneration;
  }

  /** Closes the selected entry and drops its metadata (a database switch). */
  function resetSelection(): void {
    scopeGeneration++;
    tableScope = scopeGeneration;
    selectedEntry = null;
    entryMeta = null;
    entryMetaError = "";
    atRevisionInput = "";
    atRevisionResult = null;
    atRevisionError = "";
    atRevisionBusy = false;
    showCreatePanel = false;
    editMode = false;
    modalLeaseId = "";
    modalLeaseUnknown = false;
    modalWriteMode = "sync";
    modalIfAbsent = false;
    showCasModal = false;
    casKey = "";
    casExpected = "";
    casNext = "";
    compactTarget = null;
    compactRevisionInput = "";
    // A pending delete or restore confirmation names keys of the database
    // being left: confirming it after the switch would act on the new one.
    deleteTarget = null;
    showRestoreModal = false;
    restorePhase = "form";
    restorePlan = null;
    restoreOutcome = null;
    restoreRequestBase = null;
  }

  /** Opens the detail panel for entry and loads its MVCC metadata. */
  async function selectEntry(entry: KVEntry): Promise<void> {
    const gen = scopeGeneration;
    const metaClient = client;
    selectedEntry = entry;
    entryMeta = null;
    entryMetaError = "";
    atRevisionInput = "";
    atRevisionResult = null;
    atRevisionError = "";
    try {
      const meta = await metaClient.mvcc.getRevision(entry.key);
      if (isCurrentScope(gen) && selectedEntry?.key === entry.key) entryMeta = meta;
    } catch (err: unknown) {
      if (isCurrentScope(gen) && selectedEntry?.key === entry.key) {
        entryMetaError = err instanceof Error ? err.message : String(err);
      }
    }
  }

  /** The kv.get options for the chosen read consistency (none for the default). */
  function readOptions(): { consistency?: KVReadConsistency } | undefined {
    return readConsistency === "linearizable" ? undefined : { consistency: readConsistency };
  }

  /**
   * Opens key's panel, fetching its current value with kv.get at the chosen
   * read consistency. Reports whether the read succeeded.
   */
  async function openKey(key: string): Promise<boolean> {
    const gen = scopeGeneration;
    const readClient = client;
    const opts = readOptions();
    try {
      const value = opts ? await readClient.kv.get(key, opts) : await readClient.kv.get(key);
      // The database changed while the read was in flight: its value
      // belongs to the previous database and is discarded.
      if (!isCurrentScope(gen)) return false;
      await selectEntry({ key, value });
      return true;
    } catch (err: unknown) {
      if (!isCurrentScope(gen)) return false;
      const msg = err instanceof Error ? err.message : String(err);
      // REST raises KeyNotFoundError ("key not found"); the Wails runtime
      // rejects with the Go error's string: both name a missing key.
      if (/\bnot found\b/i.test(msg)) {
        showToast("warning", `Key "${key}" does not exist.`);
        return false;
      }
      showToast("error", `Reading "${key}" (${readConsistency}) failed: ${msg}`);
      return false;
    }
  }

  /** Re-reads the selected key at the chosen read consistency and says so. */
  async function rereadSelected(): Promise<void> {
    if (selectedEntry === null) return;
    const key = selectedEntry.key;
    if (await openKey(key)) showToast("success", `Read "${key}" at ${readConsistency} consistency`);
  }

  /**
   * "Go to key": opens the key with one read at the chosen consistency. A
   * missing key is reported from that read; there is no separate exists
   * preflight, which would read at the default (linearizable) level and
   * fail an eventual read whenever quorum is unavailable.
   */
  async function goToKey(): Promise<void> {
    const key = gotoKeyInput.trim();
    if (key === "") {
      showToast("warning", "Enter a key.");
      return;
    }
    await openKey(key);
  }

  async function toggleKeysOnly(): Promise<void> {
    selectedEntry = null;
    await loadEntries();
  }

  /** Looks up the selected key's value at the entered revision. */
  async function lookupAtRevision(): Promise<void> {
    if (selectedEntry === null) return;
    const revision = Number(atRevisionInput);
    atRevisionResult = null;
    atRevisionError = "";
    if (!Number.isInteger(revision) || revision <= 0) {
      atRevisionError = "Enter a positive revision.";
      return;
    }
    const key = selectedEntry.key;
    const gen = scopeGeneration;
    const readClient = client;
    atRevisionBusy = true;
    try {
      const kv = await readClient.mvcc.getAtRevision(key, revision);
      if (isCurrentScope(gen) && selectedEntry?.key === key) atRevisionResult = kv;
    } catch (err: unknown) {
      if (isCurrentScope(gen) && selectedEntry?.key === key) {
        atRevisionError = err instanceof Error ? err.message : String(err);
      }
    } finally {
      if (isCurrentScope(gen)) atRevisionBusy = false;
    }
  }

  async function viewAsOf(): Promise<void> {
    const revision = Number(asOfRevisionInput);
    if (!Number.isFinite(revision) || revision <= 0) {
      showToast("warning", "Enter a positive revision number.");
      return;
    }
    asOfRevision = revision;
    if (selectedEntry !== null) selectedEntry = null;
    await loadEntries();
  }

  async function clearAsOf(): Promise<void> {
    asOfRevision = null;
    asOfRevisionInput = "";
    if (selectedEntry !== null) selectedEntry = null;
    await loadEntries();
  }

  function openCreatePanel(): void {
    editMode = false;
    modalKey = "";
    modalValue = "";
    modalLeaseId = "";
    modalLeaseUnknown = false;
    modalWriteMode = "sync";
    modalIfAbsent = false;
    showCreatePanel = true;
  }

  /**
   * Opens the edit form for entry once its metadata is known. While the
   * metadata is in flight the lease is unknown, so nothing is opened (Edit is
   * disabled then too); if the read failed the form opens with the lease
   * marked unknown instead of silently treating it as none.
   */
  function openEditPanel(entry: KVEntry): void {
    if (entryMetaPending) return;
    const meta = entryMeta !== null && entryMeta.key === entry.key ? entryMeta : null;
    editMode = true;
    modalKey = entry.key;
    modalValue = entry.value;
    modalLeaseId = meta?.leaseId ? String(meta.leaseId) : "";
    modalLeaseUnknown = meta === null;
    modalWriteMode = "sync";
    modalIfAbsent = false;
    showCreatePanel = true;
  }

  async function handleSaveEntry(): Promise<void> {
    if (modalKey.trim() === "") {
      showToast("warning", "Key is required.");
      return;
    }
    if (modalValue.trim() === "") {
      showToast("warning", "Value is required.");
      return;
    }

    const leaseText = String(modalLeaseId ?? "").trim();
    const leaseId = leaseText === "" ? 0 : Number(leaseText);
    if (!Number.isInteger(leaseId) || leaseId < 0) {
      showToast("warning", "Lease ID must be a positive integer.");
      return;
    }

    const ifAbsent = modalIfAbsent && !editMode;
    if (ifAbsent && leaseId > 0) {
      showToast(
        "warning",
        'Put-if-absent cannot attach a lease. Clear the Lease ID or untick "Only if absent".',
      );
      return;
    }
    // Put-if-absent and a save with a lease are always synchronous; the form
    // disables the write-mode choice for them and says so.
    const mode: KVWriteMode = ifAbsent || leaseId > 0 ? "sync" : modalWriteMode;

    modalLoading = true;
    try {
      if (ifAbsent) {
        const stored = await client.kv.putIfAbsent(modalKey, modalValue);
        if (!stored) {
          // Nothing was written: the form stays open so the user can pick
          // another key or untick "Only if absent" to overwrite.
          showToast(
            "warning",
            `Key "${modalKey}" already exists; nothing was written. Untick "Only if absent" to overwrite it.`,
          );
          return;
        }
      } else if (leaseId > 0) {
        await client.mvcc.putWithLease(modalKey, modalValue, leaseId);
      } else if (mode !== "sync") {
        await client.kv.put(modalKey, modalValue, { writeMode: mode });
      } else {
        await client.kv.put(modalKey, modalValue);
      }
      const verb = editMode ? "Updated" : "Created";
      let detail = "";
      if (ifAbsent) detail = " (it did not exist)";
      else if (leaseId > 0) detail = ` with lease ${leaseId}`;
      else if (mode !== "sync") detail = ` (write mode ${mode})`;
      showToast("success", `${verb} "${modalKey}"${detail}`);
      showCreatePanel = false;
      const savedKey = modalKey;
      const savedValue = modalValue;
      await loadEntries();
      // The open panel's metadata (lease, revision) changed with the save.
      if (selectedEntry?.key === savedKey) await selectEntry({ key: savedKey, value: savedValue });
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      modalLoading = false;
    }
  }

  /** Opens the compare-and-swap form for entry, expecting its shown value. */
  function openCasModal(entry: KVEntry): void {
    casKey = entry.key;
    casExpected = entry.value;
    casNext = "";
    showCasModal = true;
  }

  /**
   * Replaces the key's value only if it still holds the expected value
   * (kv.compareAndSwap). A mismatch writes nothing and keeps the form open.
   */
  async function handleCompareAndSwap(): Promise<void> {
    if (casNext === "") {
      showToast("warning", "New value is required.");
      return;
    }
    const gen = scopeGeneration;
    const casClient = client;
    const key = casKey;
    const next = casNext;
    casLoading = true;
    try {
      const swapped = await casClient.kv.compareAndSwap(key, casExpected, next);
      if (!isCurrentScope(gen)) return;
      if (!swapped) {
        showToast(
          "warning",
          `Not swapped: "${key}" no longer holds the expected value, or it was deleted. Nothing was written; re-read the key and try again.`,
        );
        return;
      }
      showToast("success", `Swapped "${key}": the expected value matched and was replaced.`);
      showCasModal = false;
      await loadEntries();
      if (isCurrentScope(gen) && selectedEntry?.key === key) await selectEntry({ key, value: next });
    } catch (err: unknown) {
      if (!isCurrentScope(gen)) return;
      const msg = err instanceof Error ? err.message : String(err);
      showToast("error", `Compare-and-swap on "${key}" failed: ${msg}`);
    } finally {
      casLoading = false;
    }
  }

  function requestDeleteEntry(key: string): void {
    deleteTarget = key;
  }

  async function confirmDeleteEntry(): Promise<void> {
    if (deleteTarget === null) return;
    const key = deleteTarget;
    deleteTarget = null;
    loading = true;
    try {
      await client.kv.delete(key);
      showToast("success", `Deleted "${key}"`);
      if (selectedEntry?.key === key) {
        selectedEntry = null;
      }
      await loadEntries();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      loading = false;
    }
  }

  /**
   * Returns the bulk-delete handler for a table mounted in generation
   * selectedIn: row indices selected there are refused once a database
   * switch has moved on, instead of being resolved against the new
   * database's entries.
   */
  function bulkDeleteIn(selectedIn: number): (indices: Set<number>) => Promise<void> {
    return (indices) => handleBulkDelete(indices, selectedIn);
  }

  // Set when the explorer unmounts, so a bulk delete still awaiting a
  // request sends no more once the view is gone.
  let destroyed = false;
  $effect(() => () => {
    destroyed = true;
  });

  /**
   * Reports whether a bulk delete started under profile scope s may send its
   * next request. A database switch keeps sending to the captured client,
   * which still names the old database; an unmount (a profile switch
   * unmounts the workspace before the shared client is retargeted) or a
   * different active profile stops the loop.
   */
  function bulkDeleteServerUnchanged(s: RevisionSupportScope): boolean {
    return !destroyed && revisionScope.profileId === s.profileId;
  }

  async function handleBulkDelete(indices: Set<number>, selectedIn: number): Promise<void> {
    // A selection made in an older database names rows of that listing.
    if (!isCurrentScope(selectedIn)) return;
    // The explorer stays mounted across database switches: the keys were
    // listed in this database, so every delete goes through the client
    // captured here, never the one a later switch installs.
    const deleteClient = client;
    const gen = scopeGeneration;
    // The browser client is shared and a profile connect retargets it in
    // place, so the profile the keys were listed under is captured too.
    const startScope = revisionScope;
    loading = true;
    const keysToDelete: string[] = [];
    for (const idx of indices) {
      if (entries[idx]) keysToDelete.push(entries[idx].key);
    }
    let successCount = 0;
    let failCount = 0;
    let stopped = false;
    for (const key of keysToDelete) {
      // Checked before every delete, not after the loop: a profile connect
      // or an unmount while a delete is in flight must not send the
      // remaining keys to another server.
      if (!bulkDeleteServerUnchanged(startScope)) {
        stopped = true;
        break;
      }
      try {
        await deleteClient.kv.delete(key);
        successCount++;
      } catch {
        failCount++;
      }
    }
    if (stopped) {
      const left = keysToDelete.length - successCount - failCount;
      showToast(
        "warning",
        `Bulk delete stopped after the connection changed: deleted ${successCount}, failed ${failCount}, not sent ${left}`,
      );
    } else if (failCount === 0) {
      showToast("success", `Deleted ${successCount} entries`);
    } else {
      showToast("warning", `Deleted ${successCount}, failed ${failCount}`);
    }
    // After a switch the new database's view is left to its own listing.
    if (
      destroyed ||
      !isCurrentScope(gen) ||
      client !== deleteClient ||
      revisionScope.profileId !== startScope.profileId
    )
      return;
    selectedEntry = null;
    await loadEntries();
    loading = false;
  }

  /**
   * Opens a clicked row. A live row is read again with kv.get at the chosen
   * consistency (the listing's value may be stale, or read at another
   * level); a historical row keeps the value of the revision it was listed at.
   */
  function handleRowClick(event: RowClickEvent<KVEntry>): void {
    if (!isHistorical) {
      void openKey(event.row.key);
    } else {
      void selectEntry(event.row);
    }
  }

  // ---------------------------------------------------------------------------
  // Restore workflow
  // ---------------------------------------------------------------------------

  /** Splits a keys textarea on newlines and commas, trimming and dropping blanks. */
  function parseKeysText(text: string): string[] {
    return text
      .split(/[\n,]/)
      .map((k) => k.trim())
      .filter((k) => k.length > 0);
  }

  /** Opens the restore workflow, prefilled from the current browse context. */
  function openRestoreModal(prefillKeys?: string[]): void {
    restorePhase = "form";
    restoreRevisionInput = asOfRevision !== null ? String(asOfRevision) : "";
    if (prefillKeys && prefillKeys.length > 0) {
      restoreScopeType = "keys";
      restoreScopeKeysText = prefillKeys.join("\n");
      restoreScopePrefix = "";
    } else {
      restoreScopeType = "prefix";
      restoreScopePrefix = prefixFilter;
      restoreScopeKeysText = "";
    }
    restoreForce = false;
    restoreBusy = false;
    restorePlan = null;
    restoreOutcome = null;
    restoreRequestBase = null;
    showRestoreModal = true;
  }

  function closeRestoreModal(): void {
    showRestoreModal = false;
  }

  /** Restore this one historical key: opens the workflow scoped to it. */
  function restoreSelectedEntry(): void {
    if (selectedEntry === null) return;
    openRestoreModal([selectedEntry.key]);
  }

  function buildRestoreScope(): { prefix?: string; keys?: string[] } | null {
    if (restoreScopeType === "prefix") {
      const p = restoreScopePrefix.trim();
      if (p === "") return null;
      return { prefix: p };
    }
    const keys = parseKeysText(restoreScopeKeysText);
    if (keys.length === 0) return null;
    return { keys };
  }

  async function handleRestorePreview(): Promise<void> {
    const revision = Number(restoreRevisionInput);
    if (!Number.isFinite(revision) || revision <= 0) {
      showToast("warning", "Enter a positive target revision.");
      return;
    }
    const scope = buildRestoreScope();
    if (scope === null) {
      showToast(
        "warning",
        restoreScopeType === "prefix" ? "Enter a key prefix." : "Enter at least one key.",
      );
      return;
    }

    const req: RestoreRevisionRequest = {
      revision,
      ...scope,
      dryRun: true,
      force: restoreForce,
    };

    restoreBusy = true;
    try {
      const plan = await client.mvcc.restoreToRevision(req);
      restorePlan = plan;
      restoreRequestBase = { ...req, dryRun: false };
      restorePhase = "preview";
    } catch (err: unknown) {
      // Surfaces the server's actionable message verbatim -- notably the
      // "requires raft.sm_type: mvcc" refusal a non-MVCC daemon (the
      // default) returns for every restore call.
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      restoreBusy = false;
    }
  }

  async function applyRestore(force: boolean): Promise<void> {
    if (restoreRequestBase === null) return;
    restoreBusy = true;
    try {
      const outcome = await client.mvcc.restoreToRevision({ ...restoreRequestBase, force });
      restoreOutcome = outcome;
      restoreForce = force;
      restorePhase = "result";
      if (outcome.conflicted > 0) {
        showToast(
          "warning",
          `Restored ${outcome.applied}, skipped ${outcome.skipped}; ${outcome.conflicted} key(s) left unrestored due to conflicts.`,
        );
      } else {
        showToast("success", `Restore applied: ${outcome.applied} key(s) updated.`);
      }
      await loadEntries();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      restoreBusy = false;
    }
  }

  function handleRestoreModalSubmit(): void {
    if (restorePhase === "form") {
      void handleRestorePreview();
    } else if (restorePhase === "preview") {
      void applyRestore(restoreForce);
    } else if (restoreOutcome && restoreOutcome.conflicted > 0) {
      void applyRestore(true);
    } else {
      closeRestoreModal();
    }
  }

  // ---------------------------------------------------------------------------
  // Lifecycle
  // ---------------------------------------------------------------------------

  // Re-load entries whenever the client reference changes (e.g. navigating
  // between databases) and on initial mount. Using $effect instead of onMount
  // ensures data is fetched even when the component stays mounted but receives
  // a new client prop after a database switch.
  // A database switch (a new client, scope or store fingerprint) closes the
  // open entry and drops its metadata, per-key reads still in flight are
  // discarded (scopeGeneration), and revision support is re-read from the
  // shared cache for the new store. Runs before the reload below.
  $effect.pre(() => {
    void client;
    const scope = revisionScope;
    const fingerprint = revisionFingerprint;
    untrack(() => {
      resetSelection();
      revisionsUnsupported = cachedUnsupported(scope, fingerprint);
    });
  });

  $effect(() => {
    void client;
    void revisionScope;
    void revisionFingerprint;
    // Only the dependencies above reload; state loadEntries reads is not tracked.
    untrack(() => void loadEntries());
  });
</script>

<PageHeader
  title="KV Store"
  description="Browse, create, and manage key-value pairs"
  accentColor="var(--series-1)"
>
  {#snippet actions()}
    <div class="flex items-center gap-2">
      <button class="btn btn-outline btn-sm gap-1" onclick={() => openRestoreModal()}>
        <History class="h-4 w-4" />
        Restore...
      </button>
      <button class="btn btn-ghost btn-sm" onclick={loadEntries} disabled={loading}>
        {#if loading}
          <span class="loading loading-spinner loading-xs"></span>
        {:else}
          <RefreshCw class="h-4 w-4" />
        {/if}
        Refresh
      </button>
    </div>
  {/snippet}
</PageHeader>

<!-- Search/Filter Bar -->
<div class="surface-panel mb-4 rounded-xl p-4">
  <div class="flex flex-wrap items-center gap-3">
    <div class="min-w-60 flex-1">
      <div class="join w-full max-w-md">
        <input
          type="text"
          class="input join-item input-bordered input-sm w-full font-mono"
          placeholder="Filter by key prefix..."
          bind:value={prefixFilter}
          onkeydown={(e) => e.key === "Enter" && loadEntries()}
        />
        <button class="btn btn-sm join-item" onclick={loadEntries} disabled={loading} aria-label="Search">
          <Search class="h-4 w-4" />
        </button>
      </div>
    </div>

    <div class="flex items-center gap-2">
      <label class="text-base-content/60 text-xs" for="kv-as-of-revision">As of revision</label>
      <input
        id="kv-as-of-revision"
        type="number"
        min="1"
        class="input input-bordered input-sm w-28 font-mono"
        placeholder="live"
        bind:value={asOfRevisionInput}
        onkeydown={(e) => e.key === "Enter" && viewAsOf()}
      />
      {#if !isHistorical}
        <button class="btn btn-outline btn-sm" onclick={viewAsOf} disabled={loading}>View</button>
      {:else}
        <button class="btn btn-ghost btn-sm gap-1" onclick={clearAsOf} disabled={loading}>
          <RotateCcw class="h-3.5 w-3.5" />
          Back to Live
        </button>
      {/if}
    </div>

    <div class="text-base-content/60 text-sm">
      {entries.length} entries
    </div>
  </div>

  <div class="mt-3 flex flex-wrap items-center gap-3 text-sm">
    <span class="text-base-content/70" data-testid="kv-current-revision">
      Current revision: <strong class="font-mono">{currentRevision ?? "—"}</strong>
    </span>
    {#if revisionsUnsupported}
      <span class="badge badge-ghost" data-testid="kv-revisions-unavailable">
        Revisions unavailable: this database's store keeps no revision history
      </span>
    {/if}

    <div class="join">
      <input
        type="number"
        min="1"
        class="input join-item input-bordered input-sm w-28 font-mono"
        placeholder="revision"
        aria-label="Compact revision"
        disabled={revisionsUnsupported}
        bind:value={compactRevisionInput}
        onkeydown={(e) => e.key === "Enter" && requestCompact()}
      />
      <button
        class="btn btn-outline btn-sm join-item"
        disabled={revisionsUnsupported}
        title={revisionsUnsupported ? "This database's store keeps no revision history" : undefined}
        onclick={requestCompact}
      >
        Compact to revision
      </button>
    </div>

    <div class="join">
      <input
        type="text"
        class="input join-item input-bordered input-sm w-48 font-mono"
        placeholder="Go to key..."
        aria-label="Go to key"
        bind:value={gotoKeyInput}
        disabled={isHistorical}
        onkeydown={(e) => e.key === "Enter" && goToKey()}
      />
      <button class="btn btn-sm join-item" onclick={goToKey} disabled={isHistorical}>Go</button>
    </div>

    <label class="flex items-center gap-2">
      <span class="label-text text-sm">Read consistency</span>
      <select
        class="select select-bordered select-sm"
        aria-label="Read consistency"
        data-testid="kv-read-consistency"
        title="Consistency of single-key reads: Go to key, opening a key and Re-read"
        bind:value={readConsistency}
        disabled={isHistorical}
      >
        {#each readConsistencyOptions as opt (opt.value)}
          <option value={opt.value}>{opt.label}</option>
        {/each}
      </select>
    </label>

    <label class="label cursor-pointer gap-2">
      <input
        type="checkbox"
        class="toggle toggle-sm"
        aria-label="Keys only"
        bind:checked={keysOnly}
        onchange={toggleKeysOnly}
        disabled={isHistorical}
      />
      <span class="label-text">Keys only</span>
    </label>
  </div>

  {#if isHistorical}
    <div role="alert" class="alert alert-warning mt-3 py-2 text-sm">
      <Clock class="h-4 w-4 shrink-0" />
      <span>
        Viewing historical state as of revision <strong>{asOfRevision}</strong> (read-only). Create,
        edit, and delete are disabled here; use <strong>Restore...</strong> to write this state forward
        as new revisions.
      </span>
    </div>
  {/if}
</div>

<!-- Main Content -->
<div class="surface-panel rounded-xl overflow-hidden">
  {#key tableScope}
  <CrudTable
    title={isHistorical ? `Key-Value Entries (as of revision ${asOfRevision})` : "Key-Value Entries"}
    data={entries}
    columns={visibleColumns}
    {loading}
    showCreate={!isHistorical}
    showDelete={!isHistorical}
    createLabel="Create"
    deleteLabel="Delete"
    oncreateclick={openCreatePanel}
    ondeleteselected={bulkDeleteIn(untrack(() => tableScope))}
    onrowclick={handleRowClick}
    rowKey={(row) => row.key}
    pageSize={10}
  />
  {/key}
</div>

<!-- Detail SlidePanel -->
<SlidePanel
  open={selectedEntry !== null}
  title={isHistorical ? "Historical Details" : "Details"}
  onclose={() => (selectedEntry = null)}
>
    {#if selectedEntry}
      <div class="space-y-5">
        {#if isHistorical}
          <div role="alert" class="alert alert-warning py-2 text-xs">
            <Clock class="h-4 w-4 shrink-0" />
            <span>Value shown as of revision {asOfRevision}.</span>
          </div>
        {/if}
        <div>
          <span class="text-sm font-medium text-base-content/70 block mb-1">Key</span>
          <div class="font-mono text-sm bg-base-200 rounded px-3 py-2 break-all">{selectedEntry.key}</div>
        </div>
        <div>
          <div class="flex items-center justify-between mb-1">
            <span class="text-sm font-medium text-base-content/70">Value</span>
            {#if !isHistorical}
              <button
                class="btn btn-ghost btn-xs"
                data-testid="kv-reread"
                title="Read the key again at the chosen read consistency ({readConsistency})"
                onclick={rereadSelected}
              >
                <RefreshCw class="h-3 w-3" />
                Re-read
              </button>
            {/if}
          </div>
          <div class="font-mono text-sm bg-base-200 rounded px-3 py-2 break-all max-h-64 overflow-auto whitespace-pre-wrap">{selectedEntry.value}</div>
        </div>
        <div data-testid="kv-entry-revision">
          <span class="text-sm font-medium text-base-content/70 block mb-1">Latest revision</span>
          {#if entryMeta}
            <dl class="grid grid-cols-2 gap-x-4 gap-y-1 text-sm bg-base-200 rounded px-3 py-2">
              <dt class="text-base-content/60">Create revision</dt>
              <dd class="font-mono" data-testid="kv-create-revision">{entryMeta.createRevision ?? "—"}</dd>
              <dt class="text-base-content/60">Mod revision</dt>
              <dd class="font-mono" data-testid="kv-mod-revision">{entryMeta.modRevision ?? "—"}</dd>
              <dt class="text-base-content/60">Version</dt>
              <dd class="font-mono" data-testid="kv-version">{entryMeta.version ?? "—"}</dd>
              <dt class="text-base-content/60">Lease</dt>
              <dd class="font-mono" data-testid="kv-lease">{entryMeta.leaseId ? entryMeta.leaseId : "none"}</dd>
            </dl>
          {:else if entryMetaError}
            <div class="text-error text-xs" data-testid="kv-entry-revision-error">{entryMetaError}</div>
          {:else}
            <span class="loading loading-spinner loading-xs"></span>
          {/if}
        </div>
        <div>
          <label class="text-sm font-medium text-base-content/70 block mb-1" for="kv-at-revision">
            Value at revision
          </label>
          <div class="join w-full">
            <input
              id="kv-at-revision"
              type="number"
              min="1"
              class="input join-item input-bordered input-sm w-full font-mono"
              placeholder="revision"
              bind:value={atRevisionInput}
              onkeydown={(e) => e.key === "Enter" && lookupAtRevision()}
            />
            <button class="btn btn-sm join-item" onclick={lookupAtRevision} disabled={atRevisionBusy}>
              Look up
            </button>
          </div>
          {#if atRevisionResult}
            <div
              class="mt-2 font-mono text-sm bg-base-200 rounded px-3 py-2 break-all whitespace-pre-wrap"
              data-testid="kv-at-revision-value"
            >{atRevisionResult.value}</div>
          {:else if atRevisionError}
            <div class="mt-2 text-error text-xs" data-testid="kv-at-revision-error">{atRevisionError}</div>
          {/if}
        </div>
      </div>
    {/if}
  {#snippet footer()}
    {#if selectedEntry}
      <div class="flex gap-2">
        {#if isHistorical}
          <button
            class="btn btn-sm btn-primary flex-1"
            onclick={restoreSelectedEntry}
          >
            <History class="h-4 w-4" />
            Restore This Key
          </button>
        {:else}
          <button
            class="btn btn-sm btn-outline flex-1"
            disabled={entryMetaPending}
            title={entryMetaPending ? "Reading the entry's lease..." : undefined}
            onclick={() => openEditPanel(selectedEntry!)}
          >
            <Pencil class="h-4 w-4" />
            Edit
          </button>
          <button
            class="btn btn-sm btn-outline flex-1"
            data-testid="kv-cas-open"
            title="Replace the value only if it still holds the value shown"
            onclick={() => openCasModal(selectedEntry!)}
          >
            <ArrowLeftRight class="h-4 w-4" />
            Compare &amp; swap
          </button>
          <button
            class="btn btn-sm btn-error flex-1"
            onclick={() => requestDeleteEntry(selectedEntry!.key)}
          >
            <Trash2 class="h-4 w-4" />
            Delete
          </button>
        {/if}
      </div>
    {/if}
  {/snippet}
</SlidePanel>

<!-- Create/Edit FormModal -->
<FormModal
  open={showCreatePanel}
  title={editMode ? "Edit Entry" : "Create Entry"}
  submitLabel={editMode ? "Save" : "Create"}
  loading={modalLoading}
  onsubmit={handleSaveEntry}
  oncancel={() => (showCreatePanel = false)}
>
  {#snippet body()}
    <div class="space-y-5">
      <label class="form-control w-full">
        <div class="label"><span class="label-text">Key</span></div>
        <input
          type="text"
          class="input input-bordered w-full font-mono"
          placeholder="Enter key"
          bind:value={modalKey}
          disabled={editMode}
        />
        {#if editMode}
          <div class="label"><span class="label-text-alt text-base-content/50">Key cannot be changed</span></div>
        {/if}
      </label>
      <label class="form-control w-full">
        <div class="label"><span class="label-text">Value</span></div>
        <textarea
          class="textarea textarea-bordered w-full font-mono h-32"
          placeholder="Enter value (supports JSON)"
          bind:value={modalValue}
        ></textarea>
      </label>
      <label class="form-control w-full">
        <div class="label"><span class="label-text">Lease ID (optional)</span></div>
        <input
          type="text"
          inputmode="numeric"
          class="input input-bordered w-full font-mono"
          placeholder="Attach the key to a lease; blank for none"
          bind:value={modalLeaseId}
        />
      </label>
      {#if editMode && modalLeaseUnknown}
        <div class="alert alert-warning text-sm" role="alert" data-testid="kv-lease-unknown">
          This key's lease could not be read. Enter its lease ID to keep it; saving with the
          field blank releases any lease the key is bound to.
        </div>
      {/if}
      <label class="form-control w-full">
        <div class="label"><span class="label-text">Write mode</span></div>
        <select
          class="select select-bordered w-full"
          aria-label="Write mode"
          data-testid="kv-write-mode"
          bind:value={modalWriteMode}
          disabled={(modalIfAbsent && !editMode) || String(modalLeaseId ?? "").trim() !== ""}
        >
          {#each writeModeOptions as opt (opt.value)}
            <option value={opt.value}>{opt.label}</option>
          {/each}
        </select>
        <div class="label">
          <span class="label-text-alt text-base-content/50">
            {#if (modalIfAbsent && !editMode) || String(modalLeaseId ?? "").trim() !== ""}
              Put-if-absent and saves with a lease are always written in sync mode.
            {:else}
              WAL durable acknowledges before replication and can lose the write if the leader fails.
            {/if}
          </span>
        </div>
      </label>
      {#if !editMode}
        <label class="label cursor-pointer justify-start gap-3">
          <input
            type="checkbox"
            class="checkbox checkbox-sm"
            aria-label="Only if absent"
            data-testid="kv-if-absent"
            bind:checked={modalIfAbsent}
          />
          <span class="label-text">
            Only if absent (put-if-absent): write nothing if the key already exists
          </span>
        </label>
      {/if}
    </div>
  {/snippet}
</FormModal>

<!-- Compare-and-swap FormModal -->
<FormModal
  open={showCasModal}
  title="Compare and Swap"
  submitLabel="Swap"
  loading={casLoading}
  onsubmit={handleCompareAndSwap}
  oncancel={() => (showCasModal = false)}
>
  {#snippet body()}
    <div class="space-y-5" data-testid="kv-cas-form">
      <p class="text-sm text-base-content/70">
        The new value is written only if <span class="font-mono">{casKey}</span> still holds the
        expected value. If another writer changed or deleted it, nothing is written.
      </p>
      <label class="form-control w-full">
        <div class="label"><span class="label-text">Key</span></div>
        <input type="text" class="input input-bordered w-full font-mono" value={casKey} disabled />
      </label>
      <label class="form-control w-full">
        <div class="label"><span class="label-text">Expected value</span></div>
        <textarea
          class="textarea textarea-bordered w-full font-mono h-24"
          aria-label="Expected value"
          bind:value={casExpected}
        ></textarea>
      </label>
      <label class="form-control w-full">
        <div class="label"><span class="label-text">New value</span></div>
        <textarea
          class="textarea textarea-bordered w-full font-mono h-24"
          aria-label="New value"
          placeholder="Value to write if the expected value matches"
          bind:value={casNext}
        ></textarea>
      </label>
    </div>
  {/snippet}
</FormModal>

<!-- Single-entry delete confirmation modal -->
<ConfirmModal
  open={deleteTarget !== null}
  title="Delete Entry"
  message={`Are you sure you want to delete "${deleteTarget ?? ""}"? This action cannot be undone.`}
  confirmLabel="Delete"
  variant="error"
  onconfirm={confirmDeleteEntry}
  oncancel={() => (deleteTarget = null)}
/>

<!-- Compaction confirmation modal -->
<ConfirmModal
  open={compactTarget !== null}
  title="Compact History"
  message={`Discard every revision older than ${compactTarget ?? ""}? Reads and restores below it will no longer be possible.`}
  confirmLabel="Compact"
  variant="warning"
  onconfirm={confirmCompact}
  oncancel={() => (compactTarget = null)}
/>

<!-- Restore workflow modal: form -> preview -> result -->
<FormModal
  open={showRestoreModal}
  title={restoreModalTitle}
  submitLabel={restoreModalSubmitLabel}
  loading={restoreBusy}
  onsubmit={handleRestoreModalSubmit}
  oncancel={closeRestoreModal}
>
  {#snippet body()}
    {#if restorePhase === "form"}
      <div class="space-y-5">
        <p class="text-base-content/60 text-xs">
          Restore returns a bounded set of keys to the value they held at an earlier MVCC
          revision by proposing new writes -- a logical undo, never a Raft rewind. This
          requires the target daemon to run <code class="font-mono">raft.sm_type: mvcc</code>.
        </p>
        <label class="form-control w-full">
          <div class="label"><span class="label-text">Target revision</span></div>
          <input
            type="number"
            min="1"
            class="input input-bordered w-full font-mono"
            placeholder="Revision to restore to"
            bind:value={restoreRevisionInput}
          />
        </label>
        <div class="form-control w-full">
          <div class="label"><span class="label-text">Scope</span></div>
          <div class="join">
            <button
              type="button"
              class="btn btn-sm join-item {restoreScopeType === 'prefix' ? 'btn-active' : ''}"
              onclick={() => (restoreScopeType = "prefix")}
            >
              By Prefix
            </button>
            <button
              type="button"
              class="btn btn-sm join-item {restoreScopeType === 'keys' ? 'btn-active' : ''}"
              onclick={() => (restoreScopeType = "keys")}
            >
              By Keys
            </button>
          </div>
        </div>
        {#if restoreScopeType === "prefix"}
          <label class="form-control w-full">
            <div class="label"><span class="label-text-alt">Every key beginning with this prefix</span></div>
            <input
              type="text"
              class="input input-bordered w-full font-mono"
              placeholder="e.g. users/"
              bind:value={restoreScopePrefix}
            />
          </label>
        {:else}
          <label class="form-control w-full">
            <div class="label"><span class="label-text-alt">One key per line (or comma-separated)</span></div>
            <textarea
              class="textarea textarea-bordered w-full font-mono h-24"
              placeholder={"users/1\nusers/2"}
              bind:value={restoreScopeKeysText}
            ></textarea>
          </label>
        {/if}
        <label class="label cursor-pointer justify-start gap-3">
          <input type="checkbox" class="checkbox checkbox-sm" bind:checked={restoreForce} />
          <span class="label-text">
            Force -- overwrite keys modified since the plan was computed
          </span>
        </label>
      </div>
    {:else if restorePhase === "preview" && restorePlan}
      <div class="space-y-4">
        <div role="alert" class="alert alert-info py-2 text-sm">
          <AlertTriangle class="h-4 w-4 shrink-0" />
          <span>
            This is a preview. Nothing has been written yet -- confirm to apply
            {restorePlan.changes.length} change(s) as new revisions.
          </span>
        </div>
        <div class="max-h-72 overflow-auto rounded border border-base-content/10">
          <table class="table table-xs table-pin-rows">
            <thead>
              <tr>
                <th>Action</th>
                <th>Key</th>
                <th>From Rev</th>
                <th>To Rev</th>
              </tr>
            </thead>
            <tbody>
              {#each restorePlan.changes as change (change.key)}
                <tr>
                  <td><span class="badge badge-sm">{change.action}</span></td>
                  <td class="font-mono break-all">{change.key}</td>
                  <td>{change.fromRevision || "-"}</td>
                  <td>{change.toRevision || "-"}</td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
        <p class="text-base-content/60 text-xs">
          Revision {restorePlan.revision} &middot; {restorePlan.changes.length} planned change(s) &middot;
          {restorePlan.skipped} already match and will be skipped
          {restoreForce ? " · Force is ON" : ""}
        </p>
      </div>
    {:else if restorePhase === "result" && restoreOutcome}
      <div class="space-y-4">
        {#if restoreOutcome.conflicted > 0}
          <div role="alert" class="alert alert-warning py-2 text-sm">
            <AlertTriangle class="h-4 w-4 shrink-0" />
            <span>
              {restoreOutcome.conflicted} key(s) changed since the plan was computed and were left
              untouched. Click "Retry with Force" to overwrite them, or close and re-run the
              restore once you've confirmed the newer value should be discarded.
            </span>
          </div>
        {:else}
          <div role="alert" class="alert alert-success py-2 text-sm">
            <span>Restore applied with no conflicts.</span>
          </div>
        {/if}
        <div class="stats stats-horizontal shadow-none border border-base-content/10 w-full">
          <div class="stat py-2">
            <div class="stat-title text-xs">Applied</div>
            <div class="stat-value text-lg">{restoreOutcome.applied}</div>
          </div>
          <div class="stat py-2">
            <div class="stat-title text-xs">Skipped</div>
            <div class="stat-value text-lg">{restoreOutcome.skipped}</div>
          </div>
          <div class="stat py-2">
            <div class="stat-title text-xs">Conflicted</div>
            <div class="stat-value text-lg">{restoreOutcome.conflicted}</div>
          </div>
        </div>
        {#if restoreOutcome.conflicts && restoreOutcome.conflicts.length > 0}
          <div class="max-h-56 overflow-auto rounded border border-base-content/10">
            <table class="table table-xs table-pin-rows">
              <thead>
                <tr>
                  <th>Action</th>
                  <th>Key</th>
                  <th>From Rev</th>
                  <th>To Rev</th>
                </tr>
              </thead>
              <tbody>
                {#each restoreOutcome.conflicts as change (change.key)}
                  <tr>
                    <td><span class="badge badge-sm badge-warning">{change.action}</span></td>
                    <td class="font-mono break-all">{change.key}</td>
                    <td>{change.fromRevision || "-"}</td>
                    <td>{change.toRevision || "-"}</td>
                  </tr>
                {/each}
              </tbody>
            </table>
          </div>
        {/if}
      </div>
    {/if}
  {/snippet}
</FormModal>
