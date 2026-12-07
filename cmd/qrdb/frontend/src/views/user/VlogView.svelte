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

  Verifiable logs: the database's logs, the create sheet (?sheet=create-log)
  and a sheet per log (?sheet=log-<name>) with its head, append, entries,
  proofs, signing and body expiry.
-->
<script lang="ts">
  import { untrack } from "svelte";
  import type {
    Client,
    VlogConsistencyProof,
    VlogEntry,
    VlogHead,
    VlogInclusionProof,
    VlogSignatureType,
    VlogSignHeadResult,
  } from "@qrdb/sdk";
  import { Plus, RefreshCw, ScrollText } from "@lucide/svelte";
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
  import type { Column, Option } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";

  let { client }: { client: Client } = $props();

  const CREATE_SHEET = "create-log";
  const LOG_SHEET = "log-";

  interface LogRow {
    readonly name: string;
  }

  const columns: Column<LogRow>[] = [{ id: "name", label: "Log", sortable: true, mono: true }];

  const KEY_TYPES: Option[] = [
    { value: "ed25519", label: "ed25519" },
    { value: "ecdsa-p256-sha256", label: "ecdsa-p256-sha256" },
  ];
  const CREATE_KEY_TYPES: Option[] = [...KEY_TYPES, { value: "none", label: "None (unsigned)" }];

  const textareaClass =
    "w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris";

  let logs: LogRow[] = $state([]);
  let loading = $state(false);

  // Create sheet
  let createName = $state("");
  let createOrigin = $state("");
  let createKeyType = $state("ed25519");
  let createAllowExpire = $state(false);
  let createBusy = $state(false);
  /** The key version of the log created last, shown on its sheet. */
  let created: { log: string; version: number } | null = $state(null);

  // Log sheet
  let head: VlogHead | null = $state(null);
  let appendText = $state("");
  let getFrom = $state("0");
  let getLimit = $state("100");
  let entries: VlogEntry[] = $state([]);
  let inclusionIndex = $state("0");
  let inclusionSize = $state("1");
  let inclusionProof: VlogInclusionProof | null = $state(null);
  let consistencySize1 = $state("1");
  let consistencySize2 = $state("1");
  let consistencyProof: VlogConsistencyProof | null = $state(null);
  let signedHead: VlogSignHeadResult | null = $state(null);
  let rotateKeyType = $state("ed25519");
  let rotatedKeyVersion: number | null = $state(null);
  let expireCutoff = $state("0");
  let confirmExpire = $state(false);

  const createOpen = $derived(routerStore.sheet === CREATE_SHEET);
  const selectedLog = $derived.by((): string | null => {
    const s = routerStore.sheet;
    return s.startsWith(LOG_SHEET) && s.length > LOG_SHEET.length ? s.slice(LOG_SHEET.length) : null;
  });

  function errorText(err: unknown): string {
    return err instanceof Error ? err.message : String(err);
  }

  /** Parses a non-negative integer field; shows a warning and returns null otherwise. */
  function parseCount(value: string, field: string): number | null {
    const text = String(value).trim();
    if (!/^\d+$/.test(text)) {
      showToast("warning", `${field} must be a non-negative integer.`);
      return null;
    }
    return Number(text);
  }

  function encodeBody(text: string): string {
    const bytes = new TextEncoder().encode(text);
    let binary = "";
    for (const b of bytes) binary += String.fromCharCode(b);
    return btoa(binary);
  }

  function decodeBody(b64: string): string {
    try {
      const binary = atob(b64);
      const bytes = Uint8Array.from(binary, (c) => c.charCodeAt(0));
      return new TextDecoder().decode(bytes);
    } catch {
      return b64;
    }
  }

  function resetLogState(): void {
    head = null;
    entries = [];
    inclusionProof = null;
    consistencyProof = null;
    signedHead = null;
    rotatedKeyVersion = null;
    confirmExpire = false;
  }

  async function loadLogs(): Promise<void> {
    loading = true;
    try {
      const result = await client.vlog.list();
      logs = result.logs.map((name) => ({ name }));
    } catch (err: unknown) {
      showToast("error", errorText(err));
    } finally {
      loading = false;
    }
  }

  async function loadHead(log: string): Promise<void> {
    try {
      const next = await client.vlog.head(log);
      if (selectedLog === log) head = next;
    } catch (err: unknown) {
      showToast("error", errorText(err));
    }
  }

  async function handleCreate(): Promise<void> {
    const log = createName.trim();
    const origin = createOrigin.trim();
    if (log === "" || origin === "") {
      showToast("warning", "Log name and origin are required.");
      return;
    }
    createBusy = true;
    try {
      const keyType = createKeyType as VlogSignatureType | "none";
      const result = await client.vlog.create({
        log,
        origin,
        allowExpireBodies: createAllowExpire,
        ...(keyType !== "none" ? { signingKeyType: keyType } : {}),
      });
      const version = result.key?.version;
      created = version !== undefined ? { log: result.log, version } : null;
      showToast(
        "success",
        version !== undefined ? `Log "${result.log}" created with key version ${version}.` : `Log "${result.log}" created.`,
      );
      createName = "";
      createOrigin = "";
      createAllowExpire = false;
      await loadLogs();
      openSheet(`${LOG_SHEET}${result.log}`);
    } catch (err: unknown) {
      showToast("error", errorText(err));
    } finally {
      createBusy = false;
    }
  }

  async function handleAppend(log: string): Promise<void> {
    const lines = appendText.split("\n").filter((line) => line !== "");
    if (lines.length === 0) {
      showToast("warning", "Enter at least one entry.");
      return;
    }
    try {
      const result = await client.vlog.append({ log, entries: lines.map(encodeBody) });
      showToast("success", `Appended ${result.count} entries from index ${result.firstIndex}.`);
      appendText = "";
      await loadHead(log);
    } catch (err: unknown) {
      showToast("error", errorText(err));
    }
  }

  async function handleGet(log: string): Promise<void> {
    const from = parseCount(getFrom, "From");
    if (from === null) return;
    const limit = parseCount(getLimit, "Limit");
    if (limit === null) return;
    try {
      const result = await client.vlog.get({ log, from, limit });
      entries = [...result.entries];
    } catch (err: unknown) {
      showToast("error", errorText(err));
    }
  }

  async function handleInclusion(log: string): Promise<void> {
    const index = parseCount(inclusionIndex, "Index");
    if (index === null) return;
    const size = parseCount(inclusionSize, "Size");
    if (size === null) return;
    try {
      inclusionProof = await client.vlog.proveInclusion({ log, index, size });
    } catch (err: unknown) {
      showToast("error", errorText(err));
    }
  }

  async function handleConsistency(log: string): Promise<void> {
    const size1 = parseCount(consistencySize1, "Size 1");
    if (size1 === null) return;
    const size2 = parseCount(consistencySize2, "Size 2");
    if (size2 === null) return;
    try {
      consistencyProof = await client.vlog.proveConsistency({ log, size1, size2 });
    } catch (err: unknown) {
      showToast("error", errorText(err));
    }
  }

  async function handleSignHead(log: string): Promise<void> {
    try {
      signedHead = await client.vlog.signHead(log);
      await loadHead(log);
    } catch (err: unknown) {
      showToast("error", errorText(err));
    }
  }

  async function handleRotate(log: string): Promise<void> {
    try {
      const result = await client.vlog.rotateKey({ log, signingKeyType: rotateKeyType as VlogSignatureType });
      rotatedKeyVersion = result.key.version;
      showToast("success", `Head-signing key rotated to version ${result.key.version}.`);
    } catch (err: unknown) {
      showToast("error", errorText(err));
    }
  }

  function requestExpire(): void {
    if (parseCount(expireCutoff, "Cutoff") === null) return;
    confirmExpire = true;
  }

  async function handleExpire(): Promise<void> {
    confirmExpire = false;
    const log = selectedLog;
    if (log === null) return;
    const cutoff = parseCount(expireCutoff, "Cutoff");
    if (cutoff === null) return;
    try {
      const result = await client.vlog.expireBodies({ log, cutoff });
      showToast("success", `Expired ${result.expired} bodies.`);
      await loadHead(log);
    } catch (err: unknown) {
      showToast("error", errorText(err));
    }
  }

  // The log sheet follows the route: a deep link to ?sheet=log-<name> reads
  // that log's head.
  $effect(() => {
    const log = selectedLog;
    untrack(() => {
      resetLogState();
      if (log !== null) void loadHead(log);
    });
  });

  // A new client is a new database: list its logs.
  $effect(() => {
    void client;
    untrack(() => {
      resetLogState();
      void loadLogs();
    });
  });
</script>

<div class="flex flex-col gap-6">
  <header class="flex flex-wrap items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold text-bone">Verifiable logs</h1>
      <p class="mt-1 text-sm text-lichen">Append-only Merkle logs with inclusion and consistency proofs.</p>
    </div>
    <div class="flex items-center gap-3">
      <Button icon={RefreshCw} busy={loading} onclick={() => void loadLogs()}>Refresh</Button>
      <Button variant="primary" icon={Plus} onclick={() => openSheet(CREATE_SHEET)}>Create log</Button>
    </div>
  </header>

  <Table
    caption="Logs"
    {columns}
    rows={logs}
    rowkey={(r) => r.name}
    pageSize={20}
    onrowclick={(r) => openSheet(`${LOG_SHEET}${r.name}`)}
    data-testid="vlog-list"
  >
    {#snippet empty()}
      <EmptyState
        icon={ScrollText}
        title={loading ? "Loading logs" : "No logs"}
        description="Create a log to append entries and prove them."
        actionLabel="Create log"
        onaction={() => openSheet(CREATE_SHEET)}
      />
    {/snippet}
  </Table>
</div>

<Sheet
  open={createOpen}
  title="Create log"
  description="The origin names the log in its signed checkpoints."
  onclose={closeSheet}
  data-testid="vlog-create-sheet"
>
  <form
    id="vlog-create-form"
    class="flex flex-col gap-4"
    onsubmit={(e) => {
      e.preventDefault();
      void handleCreate();
    }}
  >
    <Field label="Log name" required>
      {#snippet control(a)}<TextInput {...a} mono bind:value={createName} />{/snippet}
    </Field>
    <Field label="Origin" required>
      {#snippet control(a)}<TextInput {...a} mono placeholder="example.com/log" bind:value={createOrigin} />{/snippet}
    </Field>
    <Field label="Signing key type">
      {#snippet control(a)}<Select {...a} options={CREATE_KEY_TYPES} bind:value={createKeyType} />{/snippet}
    </Field>
    <Toggle label="Allow expiring bodies" bind:checked={createAllowExpire} />
  </form>
  {#snippet footer()}
    <Button onclick={closeSheet}>Cancel</Button>
    <Button variant="primary" type="submit" form="vlog-create-form" busy={createBusy} data-testid="vlog-create-submit">
      Create
    </Button>
  {/snippet}
</Sheet>

<Sheet
  open={selectedLog !== null}
  title={selectedLog ?? "Log"}
  description="Head, entries, proofs and signing for this log."
  onclose={closeSheet}
  data-testid="vlog-sheet"
>
  {#if selectedLog !== null}
    {@const log = selectedLog}
    <div class="flex flex-col gap-6">
      <section aria-labelledby="vlog-head-title">
        <h3 id="vlog-head-title" class="mb-2 text-sm font-medium text-bone">Head</h3>
        {#if created !== null && created.log === log}
          <p class="mb-2 text-xs text-lichen" data-testid="vlog-created-key">Key version {created.version}</p>
        {/if}
        <div data-testid="vlog-head">
          {#if head !== null}
            <dl class="grid grid-cols-[auto_1fr] gap-x-6 gap-y-2 text-sm tabular-nums">
              <dt class="text-lichen">Size</dt>
              <dd class="text-bone" data-testid="vlog-head-size">{head.size}</dd>
              <dt class="text-lichen">Root</dt>
              <dd class="break-all font-mono text-xs text-bone">{head.root}</dd>
              <dt class="text-lichen">Bodies from</dt>
              <dd class="text-bone">{head.bodiesFrom}</dd>
              <dt class="text-lichen">Checkpoint size</dt>
              <dd class="text-bone">{head.checkpointSize}</dd>
              <dt class="text-lichen">Checkpoint</dt>
              <dd class="whitespace-pre-wrap break-all font-mono text-xs text-bone">
                {head.checkpoint !== undefined ? decodeBody(head.checkpoint) : "none"}
              </dd>
            </dl>
          {:else}
            <p class="text-sm text-lichen">Reading the head…</p>
          {/if}
        </div>
      </section>

      <section class="flex flex-col gap-2" aria-labelledby="vlog-append-title">
        <h3 id="vlog-append-title" class="text-sm font-medium text-bone">Append</h3>
        <textarea
          class={textareaClass}
          rows="4"
          placeholder="One entry per line"
          aria-label="Entries to append"
          bind:value={appendText}
        ></textarea>
        <div>
          <Button variant="primary" data-testid="vlog-append-submit" onclick={() => void handleAppend(log)}>Append</Button>
        </div>
      </section>

      <section class="flex flex-col gap-2" aria-labelledby="vlog-entries-title">
        <h3 id="vlog-entries-title" class="text-sm font-medium text-bone">Entries</h3>
        <div class="flex items-end gap-3">
          <Field label="From">
            {#snippet control(a)}<TextInput {...a} inputmode="numeric" class="w-28" bind:value={getFrom} />{/snippet}
          </Field>
          <Field label="Limit">
            {#snippet control(a)}<TextInput {...a} inputmode="numeric" class="w-28" bind:value={getLimit} />{/snippet}
          </Field>
          <Button data-testid="vlog-get-submit" onclick={() => void handleGet(log)}>Get</Button>
        </div>
        <ul class="flex flex-col gap-1 font-mono text-xs text-bone" data-testid="vlog-entries">
          {#each entries as entry (entry.index)}
            <li>
              <span class="text-lichen">{entry.index}:</span>
              {entry.expired || entry.body === undefined ? "expired" : decodeBody(entry.body)}
            </li>
          {/each}
        </ul>
      </section>

      <section class="flex flex-col gap-2" aria-labelledby="vlog-inclusion-title">
        <h3 id="vlog-inclusion-title" class="text-sm font-medium text-bone">Inclusion proof</h3>
        <div class="flex items-end gap-3">
          <Field label="Inclusion index">
            {#snippet control(a)}<TextInput {...a} inputmode="numeric" class="w-28" bind:value={inclusionIndex} />{/snippet}
          </Field>
          <Field label="Inclusion size">
            {#snippet control(a)}<TextInput {...a} inputmode="numeric" class="w-28" bind:value={inclusionSize} />{/snippet}
          </Field>
          <Button data-testid="vlog-inclusion-submit" onclick={() => void handleInclusion(log)}>Prove</Button>
        </div>
        <div data-testid="vlog-inclusion-proof">
          {#if inclusionProof !== null}
            <p class="text-xs text-lichen">{inclusionProof.hashes.length} hashes</p>
            <ul class="break-all font-mono text-xs text-bone">
              {#each inclusionProof.hashes as hash, i (i)}<li>{hash}</li>{/each}
            </ul>
          {/if}
        </div>
      </section>

      <section class="flex flex-col gap-2" aria-labelledby="vlog-consistency-title">
        <h3 id="vlog-consistency-title" class="text-sm font-medium text-bone">Consistency proof</h3>
        <div class="flex items-end gap-3">
          <Field label="Consistency size 1">
            {#snippet control(a)}<TextInput {...a} inputmode="numeric" class="w-28" bind:value={consistencySize1} />{/snippet}
          </Field>
          <Field label="Consistency size 2">
            {#snippet control(a)}<TextInput {...a} inputmode="numeric" class="w-28" bind:value={consistencySize2} />{/snippet}
          </Field>
          <Button data-testid="vlog-consistency-submit" onclick={() => void handleConsistency(log)}>Prove</Button>
        </div>
        <div data-testid="vlog-consistency-proof">
          {#if consistencyProof !== null}
            <p class="text-xs text-lichen">{consistencyProof.hashes.length} hashes</p>
            <ul class="break-all font-mono text-xs text-bone">
              {#each consistencyProof.hashes as hash, i (i)}<li>{hash}</li>{/each}
            </ul>
          {/if}
        </div>
      </section>

      <section class="flex flex-col gap-2" aria-labelledby="vlog-signing-title">
        <h3 id="vlog-signing-title" class="text-sm font-medium text-bone">Signing</h3>
        <div class="flex flex-wrap items-end gap-3">
          <Button data-testid="vlog-sign-head" onclick={() => void handleSignHead(log)}>Sign head</Button>
          <Field label="New key type">
            {#snippet control(a)}<Select {...a} options={KEY_TYPES} bind:value={rotateKeyType} />{/snippet}
          </Field>
          <Button data-testid="vlog-rotate-submit" onclick={() => void handleRotate(log)}>Rotate key</Button>
          {#if rotatedKeyVersion !== null}
            <span class="text-xs text-bone" data-testid="vlog-rotated-key">Key version {rotatedKeyVersion}</span>
          {/if}
        </div>
        <div data-testid="vlog-signed-head">
          {#if signedHead !== null}
            <p class="text-xs text-lichen">Key version {signedHead.head.keyVersion}, {signedHead.head.signatureType}</p>
            <pre
              class="whitespace-pre-wrap break-all rounded-sm bg-basalt px-3 py-2 font-mono text-xs text-bone">{decodeBody(
                signedHead.checkpoint,
              )}</pre>
          {/if}
        </div>
      </section>

      <section class="flex flex-col gap-2" aria-labelledby="vlog-expire-title">
        <h3 id="vlog-expire-title" class="text-sm font-medium text-bone">Expire bodies</h3>
        <div class="flex items-end gap-3">
          <Field label="Cutoff index">
            {#snippet control(a)}<TextInput {...a} inputmode="numeric" class="w-28" bind:value={expireCutoff} />{/snippet}
          </Field>
          <Button variant="danger" data-testid="vlog-expire-submit" onclick={requestExpire}>Expire</Button>
        </div>
      </section>
    </div>
  {/if}
  {#snippet footer()}
    <Button onclick={closeSheet}>Close</Button>
  {/snippet}
</Sheet>

<ConfirmDialog
  open={confirmExpire}
  title="Expire bodies"
  message={`Remove the bodies of the entries before index ${expireCutoff} in "${selectedLog ?? ""}"? This cannot be undone.`}
  confirmLabel="Expire"
  danger
  onconfirm={() => void handleExpire()}
  oncancel={() => {
    confirmExpire = false;
  }}
  data-testid="vlog-expire-confirm"
/>
