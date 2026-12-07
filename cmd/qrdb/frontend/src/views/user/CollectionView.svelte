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

  Collections: the database's document collections on the left, the
  selected collection's documents and indexes on the right. Create
  collection opens at ?sheet=coll-create.
-->
<script lang="ts">
  import type { Client, DatabaseInfo } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { FileText, FolderOpen, Plus, RefreshCw, Trash2 } from "@lucide/svelte";
  import { Button, ConfirmDialog, EmptyState, IconButton, Skeleton, Tabs } from "../../components/ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { withRetry } from "../../lib/retry.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import CollectionCreateSheet from "../../components/collection/CollectionCreateSheet.svelte";
  import CollectionDocumentsSection from "../../components/collection/CollectionDocumentsSection.svelte";
  import CollectionIndexesSection from "../../components/collection/CollectionIndexesSection.svelte";
  import { COLL_SHEETS, CREATE_COLLECTION_SHEET, DOC_SHEET, EDIT_DOC_PREFIX } from "../../components/collection/types.ts";
  import type { CollectionClient, CollectionInfo } from "../../components/collection/types.ts";

  let { client, database }: { client: Client; database: DatabaseInfo } = $props();

  const collectionClient = $derived(
    (client as unknown as Record<string, unknown>).collection as CollectionClient | undefined,
  );

  let collections: CollectionInfo[] = $state([]);
  let loading = $state(false);
  let selected: CollectionInfo | null = $state(null);
  let dropTarget: CollectionInfo | null = $state(null);
  let tab = $state("documents");
  let documentCount = $state(0);
  let indexCount = $state(0);

  const tabs = $derived([
    { value: "documents", label: "Documents" },
    { value: "indexes", label: "Indexes", ...(indexCount > 0 ? { badge: indexCount } : {}) },
  ]);

  function errText(err: unknown): string {
    return err instanceof Error ? err.message : String(err);
  }

  async function loadCollections(): Promise<void> {
    const cc = collectionClient;
    if (cc === undefined) {
      showToast("warning", "Collection API is not available in the current SDK.");
      return;
    }
    const db = database.name;
    loading = true;
    try {
      const list = await withRetry(() => cc.list(db));
      if (db !== database.name) return;
      collections = list;
      if (selected !== null) selected = list.find((c) => c.name === selected?.name) ?? null;
      selectFromSheet(routerStore.sheet);
    } catch (err: unknown) {
      showToast("error", errText(err));
      collections = [];
    } finally {
      loading = false;
    }
  }

  function select(c: CollectionInfo): void {
    if (selected?.name === c.name) return;
    if (routerStore.sheet.startsWith(COLL_SHEETS) && routerStore.sheet !== CREATE_COLLECTION_SHEET) closeSheet();
    selected = c;
    tab = "documents";
    indexCount = 0;
  }

  // A deep link to a document, or to its edit form, names its collection;
  // select it.
  function selectFromSheet(sheet: string): void {
    const prefix = [DOC_SHEET, EDIT_DOC_PREFIX].find((p) => sheet.startsWith(p));
    if (prefix === undefined) return;
    const name = sheet.slice(prefix.length).split("/")[0];
    const c = collections.find((x) => x.name === name);
    if (c !== undefined && selected?.name !== c.name) {
      selected = c;
      tab = "documents";
    }
  }

  async function refreshSelected(): Promise<void> {
    const cc = collectionClient;
    if (cc === undefined || selected === null) return;
    try {
      const info = await cc.get(database.name, selected.name);
      if (selected?.name !== info.name) return;
      selected = info;
      collections = collections.map((c) => (c.name === info.name ? info : c));
    } catch {
      // Best effort: the list catches up on the next refresh.
    }
  }

  async function created(name: string): Promise<void> {
    closeSheet();
    await loadCollections();
    const c = collections.find((x) => x.name === name);
    if (c !== undefined) select(c);
  }

  async function confirmDrop(): Promise<void> {
    const cc = collectionClient;
    if (cc === undefined || dropTarget === null) return;
    const name = dropTarget.name;
    dropTarget = null;
    loading = true;
    try {
      await cc.drop(database.name, name);
      showToast("success", `Collection "${name}" dropped.`);
      if (selected?.name === name) {
        if (routerStore.sheet.startsWith(COLL_SHEETS)) closeSheet();
        selected = null;
      }
      await loadCollections();
    } catch (err: unknown) {
      showToast("error", errText(err));
    } finally {
      loading = false;
    }
  }

  // Another database: drop the selection and list its collections.
  $effect(() => {
    void database.name;
    untrack(() => {
      selected = null;
      collections = [];
      void loadCollections();
    });
  });

  $effect(() => {
    const sheet = routerStore.sheet;
    untrack(() => selectFromSheet(sheet));
  });
</script>

<div class="flex flex-col gap-6">
  <header class="flex flex-wrap items-start justify-between gap-3">
    <div>
      <h1 class="text-xl font-semibold text-bone">Collections</h1>
      <p class="mt-1 text-sm text-lichen">Browse and manage document collections</p>
    </div>
    <div class="flex items-center gap-2">
      <Button icon={RefreshCw} busy={loading} onclick={loadCollections}>Refresh</Button>
      <Button
        variant="primary"
        icon={Plus}
        disabled={collectionClient === undefined}
        onclick={() => openSheet(CREATE_COLLECTION_SHEET)}>Create collection</Button
      >
    </div>
  </header>

  <div class="flex flex-col gap-6 lg:flex-row">
    <section
      class="flex w-full shrink-0 flex-col rounded-lg border border-pewter bg-felt lg:w-80"
      aria-labelledby="collections-list-h"
      data-testid="collection-list"
    >
      <h2 id="collections-list-h" class="flex items-center gap-2 border-b border-pewter px-4 py-3 text-sm font-semibold text-bone">
        <FolderOpen class="size-4 text-lichen" aria-hidden="true" />
        Collections
        <span class="ml-auto text-xs font-normal text-lichen tabular-nums">{collections.length}</span>
      </h2>
      {#if loading && collections.length === 0}
        <div class="p-4"><Skeleton lines={3} label="Loading collections" /></div>
      {:else if collections.length === 0}
        <p class="px-4 py-8 text-center text-sm text-lichen">No collections found.</p>
      {:else}
        <ul class="flex flex-col gap-1 p-2">
          {#each collections as c (c.name)}
            {@const active = selected?.name === c.name}
            <li class="group flex items-center gap-1 rounded-sm {active ? 'bg-verdigris/15' : 'hover:bg-bone/6'}">
              <button
                type="button"
                class="flex min-w-0 flex-1 flex-col items-start gap-0.5 px-3 py-2 text-left"
                aria-current={active ? "true" : undefined}
                onclick={() => select(c)}
              >
                <span class="truncate text-sm font-medium text-bone">{c.name}</span>
                <span class="text-xs text-lichen">{c.document_count} docs - {c.id_strategy}</span>
              </button>
              <IconButton
                icon={Trash2}
                size="sm"
                variant="danger"
                label="Drop collection {c.name}"
                onclick={() => (dropTarget = c)}
              />
            </li>
          {/each}
        </ul>
      {/if}
    </section>

    <div class="flex min-w-0 flex-1 flex-col gap-4">
      {#if selected === null}
        <div class="rounded-lg border border-pewter bg-felt p-4">
          <EmptyState
            icon={FileText}
            title="Select a collection"
            description="Choose a collection from the list to browse its documents."
          />
        </div>
      {:else}
        <section
          class="flex flex-col gap-4 rounded-lg border border-pewter bg-felt p-4"
          aria-labelledby="collection-detail-h"
          data-testid="collection-detail"
        >
          <div class="flex flex-wrap items-center gap-3">
            <h2 id="collection-detail-h" class="text-base font-semibold text-bone">{selected.name}</h2>
            <span class="text-xs text-lichen tabular-nums">{documentCount} documents</span>
            <span class="rounded-sm border border-outline px-1.5 text-xs text-lichen">{selected.id_strategy}</span>
          </div>
          <Tabs label="Collection" {tabs} bind:value={tab}>
            {#snippet panel(value)}
              <div class="pt-4">
                {#if value === "documents" && collectionClient !== undefined}
                  <CollectionDocumentsSection
                    collections={collectionClient}
                    database={database.name}
                    collection={selected!}
                    bind:documentCount
                    onchanged={refreshSelected}
                  />
                {:else if value === "indexes"}
                  <CollectionIndexesSection
                    {client}
                    database={database.name}
                    collection={selected!.name}
                    bind:count={indexCount}
                  />
                {/if}
              </div>
            {/snippet}
          </Tabs>
        </section>
      {/if}
    </div>
  </div>
</div>

{#if collectionClient !== undefined}
  <CollectionCreateSheet
    open={routerStore.sheet === CREATE_COLLECTION_SHEET}
    collections={collectionClient}
    database={database.name}
    onclose={() => closeSheet()}
    oncreated={(name) => void created(name)}
  />
{/if}

<ConfirmDialog
  open={dropTarget !== null}
  title="Drop collection"
  message={`Drop "${dropTarget?.name ?? ""}"? All documents will be permanently deleted. This cannot be undone.`}
  confirmLabel="Drop"
  danger
  onconfirm={confirmDrop}
  oncancel={() => (dropTarget = null)}
  data-testid="collection-drop-confirm"
/>
