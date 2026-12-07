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

  One key's detail sheet: its value, its latest revision metadata (create
  and mod revision, version, lease) and a "value at revision" lookup. Live
  entries can be edited or deleted; a historical one can be restored.
-->
<script lang="ts">
  import type { Client, MVCCKeyValue } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { ArrowLeftRight, History, Pencil, RefreshCw, Trash2 } from "@lucide/svelte";
  import { Button, Field, Sheet, Skeleton, TextInput } from "../ui/index.ts";

  let {
    client,
    entry,
    meta,
    metaError,
    metaPending,
    asOfRevision,
    readConsistency = "linearizable",
    onclose,
    onedit,
    ondelete,
    onrestore,
    onreread,
    oncas,
  }: {
    client: Client;
    /** The open entry; null closes the sheet. */
    entry: { key: string; value: string } | null;
    meta: MVCCKeyValue | null;
    metaError: string;
    metaPending: boolean;
    /** The historical revision being viewed; null is live. */
    asOfRevision: number | null;
    /** Consistency of single-key reads, named by the Re-read action. */
    readConsistency?: string;
    onclose: () => void;
    onedit: () => void;
    ondelete: () => void;
    onrestore: () => void;
    /** Reads the live key again at readConsistency; absent hides Re-read. */
    onreread?: () => void;
    /** Opens the compare-and-swap form; absent hides Compare & swap. */
    oncas?: () => void;
  } = $props();

  let atRevisionInput = $state("");
  let atRevisionResult = $state<MVCCKeyValue | null>(null);
  let atRevisionError = $state("");
  let atRevisionBusy = $state(false);
  // Counts lookups, so an answer for another key or an older lookup is dropped.
  let lookupSeq = 0;

  const historical = $derived(asOfRevision !== null);

  // Another entry starts with an empty lookup.
  $effect(() => {
    void entry?.key;
    untrack(() => {
      lookupSeq++;
      atRevisionInput = "";
      atRevisionResult = null;
      atRevisionError = "";
      atRevisionBusy = false;
    });
  });

  async function lookupAtRevision(): Promise<void> {
    if (entry === null) return;
    const revision = Number(atRevisionInput);
    atRevisionResult = null;
    atRevisionError = "";
    if (!Number.isInteger(revision) || revision <= 0) {
      atRevisionError = "Enter a positive revision.";
      return;
    }
    const seq = ++lookupSeq;
    atRevisionBusy = true;
    try {
      const kv = await client.mvcc.getAtRevision(entry.key, revision);
      if (seq === lookupSeq) atRevisionResult = kv;
    } catch (err: unknown) {
      if (seq === lookupSeq) atRevisionError = err instanceof Error ? err.message : String(err);
    } finally {
      if (seq === lookupSeq) atRevisionBusy = false;
    }
  }
</script>

<Sheet
  open={entry !== null}
  title={historical ? "Historical details" : "Details"}
  {...historical ? { description: `Value shown as of revision ${asOfRevision}.` } : {}}
  {onclose}
  data-testid="kv-entry-sheet"
>
  {#if entry !== null}
    <div class="flex flex-col gap-5">
      <div>
        <h3 class="mb-1 text-xs text-lichen">Key</h3>
        <p class="break-all rounded-sm bg-basalt px-3 py-2 font-mono text-sm text-bone">{entry.key}</p>
      </div>
      <div>
        <div class="mb-1 flex items-center justify-between">
          <h3 class="text-xs text-lichen">Value</h3>
          {#if !historical && onreread}
            <Button
              variant="ghost"
              size="sm"
              icon={RefreshCw}
              data-testid="kv-reread"
              title="Read the key again at the chosen read consistency ({readConsistency})"
              onclick={onreread}>Re-read</Button
            >
          {/if}
        </div>
        <pre
          class="max-h-64 overflow-auto whitespace-pre-wrap break-all rounded-sm bg-basalt px-3 py-2 font-mono text-sm text-bone">{entry.value}</pre>
      </div>
      <div data-testid="kv-entry-revision">
        <h3 class="mb-1 text-xs text-lichen">Latest revision</h3>
        {#if meta}
          <dl class="grid grid-cols-2 gap-x-4 gap-y-1 rounded-sm bg-basalt px-3 py-2 text-sm">
            <dt class="text-lichen">Create revision</dt>
            <dd class="font-mono text-bone tabular-nums" data-testid="kv-create-revision">{meta.createRevision ?? "—"}</dd>
            <dt class="text-lichen">Mod revision</dt>
            <dd class="font-mono text-bone tabular-nums" data-testid="kv-mod-revision">{meta.modRevision ?? "—"}</dd>
            <dt class="text-lichen">Version</dt>
            <dd class="font-mono text-bone tabular-nums" data-testid="kv-version">{meta.version ?? "—"}</dd>
            <dt class="text-lichen">Lease</dt>
            <dd class="font-mono text-bone" data-testid="kv-lease">{meta.leaseId ? meta.leaseId : "none"}</dd>
          </dl>
        {:else if metaError}
          <p class="text-xs text-bone" role="alert" data-testid="kv-entry-revision-error">{metaError}</p>
        {:else}
          <Skeleton height="h-16" label="Loading revision" />
        {/if}
      </div>
      <form
        class="flex items-end gap-2"
        onsubmit={(e) => {
          e.preventDefault();
          void lookupAtRevision();
        }}
      >
        <div class="flex-1">
          <Field label="Value at revision">
            {#snippet control(a)}
              <TextInput {...a} type="number" min="1" mono placeholder="revision" bind:value={atRevisionInput} />
            {/snippet}
          </Field>
        </div>
        <Button type="submit" busy={atRevisionBusy}>Look up</Button>
      </form>
      {#if atRevisionResult}
        <pre
          class="whitespace-pre-wrap break-all rounded-sm bg-basalt px-3 py-2 font-mono text-sm text-bone"
          data-testid="kv-at-revision-value">{atRevisionResult.value}</pre>
      {/if}
      {#if atRevisionError}
        <p class="text-xs text-bone" role="alert" data-testid="kv-at-revision-error">{atRevisionError}</p>
      {/if}
    </div>
  {/if}
  {#snippet footer()}
    {#if historical}
      <Button variant="primary" icon={History} onclick={onrestore}>Restore this key</Button>
    {:else}
      <Button
        icon={Pencil}
        disabled={metaPending}
        title={metaPending ? "Reading the entry's lease..." : undefined}
        onclick={onedit}>Edit</Button
      >
      {#if oncas}
        <Button
          icon={ArrowLeftRight}
          data-testid="kv-cas-open"
          title="Replace the value only if it still holds the value shown"
          onclick={oncas}>Compare &amp; swap</Button
        >
      {/if}
      <Button variant="danger" icon={Trash2} onclick={ondelete}>Delete</Button>
    {/if}
  {/snippet}
</Sheet>
