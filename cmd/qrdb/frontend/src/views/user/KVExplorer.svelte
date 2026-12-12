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
  import type { Client, KVReadConsistency, KVWriteMode, MVCCKeyValue } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { Clock, Database, History, Plus, RefreshCw, RotateCcw, Search, Trash2 } from "@lucide/svelte";
  import {
    Button,
    ConfirmDialog,
    EmptyState,
    Field,
    Select,
    Sheet,
    Table,
    TextInput,
    Toggle,
  } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { withRetry } from "../../lib/retry.ts";
  import { rangeBoundsForPrefix } from "../../lib/kvRange.ts";
  import { revisionSupportCache, type RevisionSupportScope } from "../../lib/revisionSupportCache.ts";
  import KVEntrySheet from "../../components/kv/KVEntrySheet.svelte";
  import KVRestoreSheet from "../../components/kv/KVRestoreSheet.svelte";

  // Deep links: ?sheet=kv-key-<key> opens a key, kv-create the create
  // form, kv-edit-<key> the edit form of that key, kv-restore the restore sheet.
  const KV_SHEETS = "kv-";
  const ENTRY_SHEET = "kv-key-";
  const CREATE_SHEET = "kv-create";
  const EDIT_SHEET = "kv-edit-";
  const RESTORE_SHEET = "kv-restore";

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

  // ---------------------------------------------------------------------------
  // State
  // ---------------------------------------------------------------------------

  let entries: KVEntry[] = $state([]);
  let loading: boolean = $state(false);
  let prefixFilter: string = $state("");

  // Create / edit form, open at ?sheet=kv-create or kv-edit.
  const editMode = $derived(routerStore.sheet.startsWith(EDIT_SHEET));
  const showCreatePanel = $derived(routerStore.sheet === CREATE_SHEET || editMode);
  // The key whose value and lease fill the edit form; null until loaded.
  // The edit route names its key, so a reload or a history step back to an
  // edit form loads that key rather than editing whatever was open last.
  let editLoadedKey: string | null = $state(null);
  let editLoading: boolean = $state(false);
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

  // Put-if-absent and a save with a lease are always written in sync mode.
  const writeModeLocked = $derived((modalIfAbsent && !editMode) || String(modalLeaseId ?? "").trim() !== "");

  // "Go to key" (one kv.get at the chosen consistency) and the keys-only listing (kv.list).
  let gotoKeyInput: string = $state("");
  let keysOnly: boolean = $state(false);

  // As-of (historical) browse. asOfRevision is the revision currently being
  // viewed; null means "live". Set independently of the input text so a
  // typo mid-edit doesn't change what's displayed until "View" is clicked.
  let asOfRevisionInput: string = $state("");
  let asOfRevision: number | null = $state(null);

  // Restore sheet (?sheet=kv-restore) and the keys it opens scoped to.
  const showRestoreModal = $derived(routerStore.sheet === RESTORE_SHEET);
  let restoreKeys: string[] = $state([]);

  // Rows ticked for a bulk delete, by key, and the generation they were
  // ticked in; a database switch clears them.
  let selectedKeys: Set<string> = $state(new Set());
  let bulkDeleteOpen = $state(false);

  // ---------------------------------------------------------------------------
  // Column Definitions
  // ---------------------------------------------------------------------------

  const SELECT_COLUMN = "select";
  const browseColumns: Column<KVEntry>[] = [
    { id: SELECT_COLUMN, label: "Select", width: "w-10", value: () => "" },
    { id: "key", label: "Key", sortable: true, mono: true, value: (e) => e.key },
    { id: "value", label: "Value", mono: true, value: (e) => e.value },
  ];

  // ---------------------------------------------------------------------------
  // Derived
  // ---------------------------------------------------------------------------

  const isHistorical = $derived(asOfRevision !== null);

  // Keys-only listing has no values, so the Value column is dropped; a
  // historical view is read-only, so it has no selection.
  const visibleColumns = $derived(
    browseColumns.filter(
      (c) => !(c.id === "value" && keysOnly && asOfRevision === null) && !(c.id === SELECT_COLUMN && isHistorical),
    ),
  );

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

  /** Reports whether a read started in generation gen is still current. */
  function isCurrentScope(gen: number): boolean {
    return gen === scopeGeneration;
  }

  /** Closes the selected entry and drops its metadata (a database switch). */
  function resetSelection(): void {
    scopeGeneration++;
    selectedEntry = null;
    entryMeta = null;
    entryMetaError = "";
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
    selectedKeys = new Set();
    bulkDeleteOpen = false;
    // The first run (the mount) keeps a deep-linked sheet; a switch closes
    // whatever kv sheet belonged to the database being left.
    if (scopeGeneration > 1 && routerStore.sheet.startsWith(KV_SHEETS)) closeSheet();
  }

  /** Opens the detail panel for entry and loads its MVCC metadata. */
  async function selectEntry(entry: KVEntry): Promise<void> {
    const gen = scopeGeneration;
    const metaClient = client;
    selectedEntry = entry;
    entryMeta = null;
    entryMetaError = "";
    openSheet(`${ENTRY_SHEET}${entry.key}`);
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
    closeEntry();
    await loadEntries();
  }

  async function viewAsOf(): Promise<void> {
    const revision = Number(asOfRevisionInput);
    if (!Number.isFinite(revision) || revision <= 0) {
      showToast("warning", "Enter a positive revision number.");
      return;
    }
    asOfRevision = revision;
    closeEntry();
    await loadEntries();
  }

  async function clearAsOf(): Promise<void> {
    asOfRevision = null;
    asOfRevisionInput = "";
    closeEntry();
    await loadEntries();
  }

  function openCreatePanel(): void {
    modalKey = "";
    modalValue = "";
    modalLeaseId = "";
    modalLeaseUnknown = false;
    modalWriteMode = "sync";
    modalIfAbsent = false;
    openSheet(CREATE_SHEET);
  }

  /** Closes the open entry and its sheet. */
  function closeEntry(): void {
    selectedEntry = null;
    if (routerStore.sheet.startsWith(ENTRY_SHEET)) closeSheet();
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
    modalKey = entry.key;
    modalValue = entry.value;
    modalLeaseId = meta?.leaseId ? String(meta.leaseId) : "";
    modalLeaseUnknown = meta === null;
    modalWriteMode = "sync";
    modalIfAbsent = false;
    editLoadedKey = entry.key;
    editLoading = false;
    openSheet(`${EDIT_SHEET}${entry.key}`);
  }

  /** Fills the edit form for key from the database: its value and lease. */
  async function loadEditForm(key: string): Promise<void> {
    const gen = scopeGeneration;
    const readClient = client;
    editLoadedKey = key;
    editLoading = true;
    modalKey = key;
    modalValue = "";
    modalLeaseId = "";
    modalLeaseUnknown = false;
    modalWriteMode = "sync";
    modalIfAbsent = false;
    const current = (): boolean => isCurrentScope(gen) && editLoadedKey === key;
    const [value, meta] = await Promise.allSettled([readClient.kv.get(key), readClient.mvcc.getRevision(key)]);
    if (!current()) return;
    if (value.status === "rejected") {
      editLoading = false;
      editLoadedKey = null;
      showToast("error", value.reason instanceof Error ? value.reason.message : String(value.reason));
      closeSheet();
      return;
    }
    modalValue = value.value;
    if (meta.status === "fulfilled") {
      modalLeaseId = meta.value.leaseId ? String(meta.value.leaseId) : "";
    } else {
      modalLeaseUnknown = true;
    }
    if (selectedEntry?.key !== key) selectedEntry = { key, value: value.value };
    editLoading = false;
  }

  async function handleSaveEntry(): Promise<void> {
    if (editMode && editLoading) return;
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
      const savedKey = modalKey;
      const savedValue = modalValue;
      const wasEdit = editMode;
      if (!wasEdit) closeSheet();
      await loadEntries();
      // An edit returns to the entry's details, whose metadata (lease,
      // revision) changed with the save.
      if (wasEdit) await selectEntry({ key: savedKey, value: savedValue });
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
      if (selectedEntry?.key === key) closeEntry();
      await loadEntries();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      loading = false;
    }
  }

  // Generation the bulk-delete confirmation was opened in.
  let bulkDeleteGeneration = 0;

  function toggleSelected(key: string, on: boolean): void {
    const next = new Set(selectedKeys);
    if (on) next.add(key);
    else next.delete(key);
    selectedKeys = next;
  }

  const allSelected = $derived(entries.length > 0 && entries.every((e) => selectedKeys.has(e.key)));

  function toggleAll(on: boolean): void {
    selectedKeys = on ? new Set(entries.map((e) => e.key)) : new Set();
  }

  function requestBulkDelete(): void {
    bulkDeleteGeneration = scopeGeneration;
    bulkDeleteOpen = true;
  }

  function confirmBulkDelete(): void {
    bulkDeleteOpen = false;
    const keys = [...selectedKeys];
    void handleBulkDelete(keys, bulkDeleteGeneration);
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

  async function handleBulkDelete(keysToDelete: string[], selectedIn: number): Promise<void> {
    // A selection made in an older database names keys of that database.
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
    selectedKeys = new Set();
    closeEntry();
    await loadEntries();
    loading = false;
  }

  /**
   * Opens a clicked row. A live row is read again with kv.get at the chosen
   * consistency (the listing's value may be stale, or read at another
   * level); a historical row keeps the value of the revision it was listed at.
   */
  function handleRowClick(row: KVEntry): void {
    if (!isHistorical) {
      void openKey(row.key);
    } else {
      void selectEntry(row);
    }
  }

  // ---------------------------------------------------------------------------
  // Restore workflow (KVRestoreSheet)
  // ---------------------------------------------------------------------------

  /** Opens the restore sheet, scoped to keys or else to the prefix filter. */
  function openRestoreModal(prefillKeys: string[] = []): void {
    restoreKeys = prefillKeys;
    openSheet(RESTORE_SHEET);
  }

  /** Restore this one historical key: opens the workflow scoped to it. */
  function restoreSelectedEntry(): void {
    if (selectedEntry === null) return;
    openRestoreModal([selectedEntry.key]);
  }

  // The sheet in the URL drives the open entry: closing its sheet (Escape,
  // Back) closes the entry, and a deep link to a key opens it.
  $effect(() => {
    const sheet = routerStore.sheet;
    untrack(() => {
      if (!sheet.startsWith(EDIT_SHEET)) editLoadedKey = null;
      if (sheet.startsWith(ENTRY_SHEET)) {
        const key = sheet.slice(ENTRY_SHEET.length);
        if (selectedEntry?.key !== key) void openKey(key);
      } else if (sheet.startsWith(EDIT_SHEET)) {
        const key = sheet.slice(EDIT_SHEET.length);
        if (editLoadedKey !== key) void loadEditForm(key);
      } else if (sheet !== RESTORE_SHEET && selectedEntry !== null) {
        selectedEntry = null;
      }
    });
  });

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

<div class="flex flex-col gap-6">
  <header class="flex flex-wrap items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold text-bone">Keys</h1>
      <p class="mt-1 text-sm text-lichen">Browse, write and restore key-value pairs and their revisions.</p>
    </div>
    <div class="flex items-center gap-3">
      <Button icon={History} onclick={() => openRestoreModal()}>Restore...</Button>
      <Button icon={RefreshCw} busy={loading} onclick={() => void loadEntries()}>Refresh</Button>
      {#if !isHistorical}
        <Button variant="primary" icon={Plus} onclick={openCreatePanel}>Create entry</Button>
      {/if}
    </div>
  </header>

  <section class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4" aria-label="Scan" data-testid="kv-scanner">
    <div class="flex flex-wrap items-end gap-3">
      <form
        class="flex min-w-60 flex-1 items-end gap-2"
        onsubmit={(e) => {
          e.preventDefault();
          void loadEntries();
        }}
      >
        <div class="w-full max-w-md">
          <Field label="Key prefix">
            {#snippet control(a)}
              <TextInput {...a} mono placeholder="Filter by key prefix..." bind:value={prefixFilter} />
            {/snippet}
          </Field>
        </div>
        <Button type="submit" icon={Search} disabled={loading} aria-label="Search">Scan</Button>
      </form>
      <form
        class="flex items-end gap-2"
        onsubmit={(e) => {
          e.preventDefault();
          void viewAsOf();
        }}
      >
        <div class="w-32">
          <Field label="As of revision">
            {#snippet control(a)}
              <TextInput {...a} type="number" min="1" mono placeholder="live" bind:value={asOfRevisionInput} />
            {/snippet}
          </Field>
        </div>
        {#if !isHistorical}
          <Button type="submit" disabled={loading}>View</Button>
        {:else}
          <Button variant="ghost" icon={RotateCcw} disabled={loading} onclick={() => void clearAsOf()}>Back to live</Button>
        {/if}
      </form>
      <span class="pb-2 text-sm text-lichen tabular-nums">{entries.length} entries</span>
    </div>

    <div class="flex flex-wrap items-end gap-3">
      <form
        class="flex items-end gap-2"
        onsubmit={(e) => {
          e.preventDefault();
          void goToKey();
        }}
      >
        <div class="w-48">
          <Field label="Go to key">
            {#snippet control(a)}
              <TextInput {...a} mono placeholder="Go to key..." disabled={isHistorical} bind:value={gotoKeyInput} />
            {/snippet}
          </Field>
        </div>
        <Button type="submit" disabled={isHistorical}>Go</Button>
      </form>
      <div class="w-52">
        <Field label="Read consistency">
          {#snippet control(a)}
            <Select
              {...a}
              options={readConsistencyOptions}
              data-testid="kv-read-consistency"
              title="Consistency of single-key reads: Go to key, opening a key and Re-read"
              disabled={isHistorical}
              bind:value={() => readConsistency, (v) => (readConsistency = v as KVReadConsistency)}
            />
          {/snippet}
        </Field>
      </div>
      <form
        class="flex items-end gap-2"
        onsubmit={(e) => {
          e.preventDefault();
          requestCompact();
        }}
      >
        <div class="w-32">
          <Field label="Compact revision">
            {#snippet control(a)}
              <TextInput {...a} type="number" min="1" mono placeholder="revision" disabled={revisionsUnsupported} bind:value={compactRevisionInput} />
            {/snippet}
          </Field>
        </div>
        <Button
          type="submit"
          disabled={revisionsUnsupported}
          title={revisionsUnsupported ? "This database's store keeps no revision history" : undefined}
        >
          Compact to revision
        </Button>
      </form>
      <div class="pb-1.5">
        <Toggle label="Keys only" bind:checked={keysOnly} disabled={isHistorical} onchange={() => void toggleKeysOnly()} />
      </div>
    </div>

    <div class="flex flex-wrap items-center gap-3 text-sm">
      <span class="text-lichen" data-testid="kv-current-revision">
        Current revision: <strong class="font-mono text-bone tabular-nums">{currentRevision ?? "—"}</strong>
      </span>
      {#if revisionsUnsupported}
        <span class="rounded-full border border-pewter px-2 py-0.5 text-xs text-lichen" data-testid="kv-revisions-unavailable">
          Revisions unavailable: this database's store keeps no revision history
        </span>
      {/if}
    </div>

    {#if isHistorical}
      <p role="alert" class="flex items-start gap-2 rounded-md border border-pewter bg-basalt p-3 text-sm text-bone">
        <Clock class="mt-0.5 h-4 w-4 shrink-0" aria-hidden="true" />
        <span>
          Viewing historical state as of revision <strong>{asOfRevision}</strong> (read-only). Create, edit and
          delete are disabled here; use <strong>Restore...</strong> to write this state forward as new revisions.
        </span>
      </p>
    {/if}
  </section>

  <section class="flex flex-col gap-2">
    {#if !isHistorical && entries.length > 0}
      <div class="flex min-h-8 items-center gap-3 text-sm text-lichen" data-testid="kv-selection">
        <label class="flex items-center gap-2">
          <input
            type="checkbox"
            class="size-4 accent-verdigris"
            aria-label="Select all rows"
            checked={allSelected}
            indeterminate={selectedKeys.size > 0 && !allSelected}
            onchange={(ev) => toggleAll(ev.currentTarget.checked)}
          />
          <span>Select all</span>
        </label>
        {#if selectedKeys.size > 0}
          <span class="tabular-nums">{selectedKeys.size} selected</span>
          <Button variant="danger" size="sm" icon={Trash2} onclick={requestBulkDelete}>Delete {selectedKeys.size} selected</Button>
          <Button variant="ghost" size="sm" onclick={() => (selectedKeys = new Set())}>Clear selection</Button>
        {/if}
      </div>
    {/if}
    <Table
      caption={isHistorical ? `Entries as of revision ${asOfRevision}` : "Entries"}
      columns={visibleColumns}
      rows={entries}
      rowkey={(e) => e.key}
      pageSize={10}
      onrowclick={handleRowClick}
      data-testid="kv-table"
    >
      {#snippet cell(e, col)}
        {#if col.id === SELECT_COLUMN}
          <input
            type="checkbox"
            class="size-4 accent-verdigris"
            aria-label="Select {e.key}"
            checked={selectedKeys.has(e.key)}
            onclick={(ev) => ev.stopPropagation()}
            onchange={(ev) => toggleSelected(e.key, ev.currentTarget.checked)}
          />
        {:else if col.id === "key"}
          <span class="break-all font-mono">{e.key}</span>
        {:else}
          <span class="line-clamp-2 break-all font-mono">{e.value}</span>
        {/if}
      {/snippet}
      {#snippet empty()}
        {#if !loading}
          <EmptyState
            icon={Database}
            title={prefixFilter === "" ? "No keys" : "No keys match this prefix"}
            description={isHistorical ? "No keys existed at this revision." : "Create an entry to store a value under a key."}
          />
        {/if}
      {/snippet}
    </Table>
  </section>
</div>

<KVEntrySheet
  {client}
  entry={routerStore.sheet.startsWith(ENTRY_SHEET) ? selectedEntry : null}
  meta={entryMeta}
  metaError={entryMetaError}
  metaPending={entryMetaPending}
  {asOfRevision}
  {readConsistency}
  onclose={closeEntry}
  onedit={() => selectedEntry !== null && openEditPanel(selectedEntry)}
  ondelete={() => selectedEntry !== null && requestDeleteEntry(selectedEntry.key)}
  onrestore={restoreSelectedEntry}
  onreread={() => void rereadSelected()}
  oncas={() => selectedEntry !== null && openCasModal(selectedEntry)}
/>

<Sheet
  open={showCreatePanel}
  title={editMode ? "Edit entry" : "Create entry"}
  onclose={() => closeSheet()}
  data-testid="kv-form-sheet"
>
  <form
    id="kv-entry-form"
    novalidate
    class="flex flex-col gap-4"
    onsubmit={(e) => {
      e.preventDefault();
      void handleSaveEntry();
    }}
  >
    <Field label="Key" required {...editMode ? { hint: "Key cannot be changed" } : {}}>
      {#snippet control(a)}<TextInput {...a} mono placeholder="Enter key" disabled={editMode} bind:value={modalKey} />{/snippet}
    </Field>
    <div class="flex flex-col gap-1">
      <label for="kv-entry-value" class="text-sm font-medium text-bone">Value</label>
      <textarea
        id="kv-entry-value"
        class="min-h-32 w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris"
        placeholder="Enter value (supports JSON)"
        bind:value={modalValue}
      ></textarea>
    </div>
    <Field label="Lease ID" hint="Optional. Attach the key to a lease; blank for none.">
      {#snippet control(a)}
        <TextInput {...a} inputmode="numeric" mono placeholder="Attach the key to a lease; blank for none" bind:value={modalLeaseId} />
      {/snippet}
    </Field>
    {#if editMode && modalLeaseUnknown}
      <p role="alert" class="rounded-md border border-wax bg-basalt p-3 text-sm text-bone" data-testid="kv-lease-unknown">
        This key's lease could not be read. Enter its lease ID to keep it; saving with the field blank releases any
        lease the key is bound to.
      </p>
    {/if}
    <Field
      label="Write mode"
      hint={writeModeLocked
        ? "Put-if-absent and saves with a lease are always written in sync mode."
        : "WAL durable acknowledges before replication and can lose the write if the leader fails."}
    >
      {#snippet control(a)}
        <Select
          {...a}
          options={writeModeOptions}
          data-testid="kv-write-mode"
          disabled={writeModeLocked}
          bind:value={() => modalWriteMode, (v) => (modalWriteMode = v as KVWriteMode)}
        />
      {/snippet}
    </Field>
    {#if !editMode}
      <label class="flex items-center gap-2 text-sm text-bone">
        <input
          type="checkbox"
          class="size-4 accent-verdigris"
          aria-label="Only if absent"
          data-testid="kv-if-absent"
          bind:checked={modalIfAbsent}
        />
        <span>Only if absent (put-if-absent): write nothing if the key already exists</span>
      </label>
    {/if}
  </form>
  {#snippet footer()}
    <Button onclick={() => closeSheet()} disabled={modalLoading}>Cancel</Button>
    <Button variant="primary" type="submit" form="kv-entry-form" busy={modalLoading} disabled={editMode && editLoading}>{editMode ? "Save" : "Create"}</Button>
  {/snippet}
</Sheet>

<Sheet
  open={showCasModal}
  title="Compare and swap"
  onclose={() => (showCasModal = false)}
  data-testid="kv-cas-sheet"
>
  <form
    id="kv-cas-form"
    novalidate
    class="flex flex-col gap-4"
    data-testid="kv-cas-form"
    onsubmit={(e) => {
      e.preventDefault();
      void handleCompareAndSwap();
    }}
  >
    <p class="text-sm text-lichen">
      The new value is written only if <span class="font-mono text-bone">{casKey}</span> still holds the expected
      value. If another writer changed or deleted it, nothing is written.
    </p>
    <Field label="Key">
      {#snippet control(a)}<TextInput {...a} mono value={casKey} disabled />{/snippet}
    </Field>
    <div class="flex flex-col gap-1">
      <label for="kv-cas-expected" class="text-sm font-medium text-bone">Expected value</label>
      <textarea
        id="kv-cas-expected"
        class="min-h-24 w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris"
        bind:value={casExpected}
      ></textarea>
    </div>
    <div class="flex flex-col gap-1">
      <label for="kv-cas-next" class="text-sm font-medium text-bone">New value</label>
      <textarea
        id="kv-cas-next"
        class="min-h-24 w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris"
        placeholder="Value to write if the expected value matches"
        bind:value={casNext}
      ></textarea>
    </div>
  </form>
  {#snippet footer()}
    <Button onclick={() => (showCasModal = false)} disabled={casLoading}>Cancel</Button>
    <Button variant="primary" type="submit" form="kv-cas-form" busy={casLoading}>Swap</Button>
  {/snippet}
</Sheet>

<KVRestoreSheet
  {client}
  open={showRestoreModal}
  revision={asOfRevision !== null ? String(asOfRevision) : ""}
  prefix={prefixFilter}
  keys={restoreKeys}
  onclose={() => closeSheet()}
  onapplied={() => void loadEntries()}
/>

<ConfirmDialog
  open={deleteTarget !== null}
  title="Delete entry"
  message={`Delete "${deleteTarget ?? ""}"? This cannot be undone.`}
  confirmLabel="Delete"
  danger
  onconfirm={() => void confirmDeleteEntry()}
  oncancel={() => (deleteTarget = null)}
  data-testid="kv-delete-confirm"
/>

<ConfirmDialog
  open={bulkDeleteOpen}
  title="Delete selected entries"
  message={`Delete ${selectedKeys.size} selected entr${selectedKeys.size === 1 ? "y" : "ies"}? This cannot be undone.`}
  confirmLabel="Delete"
  danger
  onconfirm={confirmBulkDelete}
  oncancel={() => (bulkDeleteOpen = false)}
  data-testid="kv-bulk-delete-confirm"
/>

<ConfirmDialog
  open={compactTarget !== null}
  title="Compact history"
  message={`Discard every revision older than ${compactTarget ?? ""}? Reads and restores below it will no longer be possible.`}
  confirmLabel="Compact"
  onconfirm={() => void confirmCompact()}
  oncancel={() => (compactTarget = null)}
  data-testid="kv-compact-confirm"
/>
