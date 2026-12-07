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

  The vector sheet (?sheet=vec-v-<namespace>/<id>): one vector read with
  getVector, its values and its metadata editor.
-->
<script lang="ts">
  import type { VectorData } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { Trash2 } from "@lucide/svelte";
  import { Button, Field, Sheet, Skeleton } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { errMessage, parseJsonObject, type VectorClient } from "./vector.ts";

  let {
    target,
    vector,
    onclose,
    onchanged,
    ondelete,
  }: {
    /** The vector the sheet shows, or null when it is closed. */
    target: { namespace: string; id: string } | null;
    vector: VectorClient;
    onclose: () => void;
    onchanged: () => void;
    ondelete: (id: string) => void;
  } = $props();

  /** The authoritative copy, read with getVector. */
  let detail: VectorData | null = $state(null);
  let metadata = $state("{}");
  let loading = $state(false);
  let error = $state("");

  // gen counts targets; a getVector or updateMetadata response applies only
  // while its target is still the one shown.
  let gen = 0;

  async function load(g: number, t: { namespace: string; id: string }): Promise<void> {
    loading = true;
    error = "";
    try {
      const v = await vector.getVector({ namespace: t.namespace, id: t.id });
      if (g !== gen) return;
      detail = v;
      metadata = JSON.stringify(v.metadata ?? {}, null, 2);
    } catch (err: unknown) {
      if (g !== gen) return;
      detail = null;
      error = errMessage(err);
    } finally {
      if (g === gen) loading = false;
    }
  }

  async function save(): Promise<void> {
    const g = gen;
    const t = target;
    if (t === null) return;
    // updateMetadata replaces the stored metadata: only an editor seeded by
    // a successful getVector of this target may write it.
    if (loading || detail === null) {
      showToast("error", "The vector could not be read; reopen it before saving metadata.");
      return;
    }
    const md = parseJsonObject(metadata, "Metadata");
    if (typeof md === "string") {
      showToast("warning", md);
      return;
    }
    loading = true;
    try {
      await vector.updateMetadata({ namespace: t.namespace, id: t.id, metadata: md });
      showToast("success", `Metadata of vector "${t.id}" updated.`);
      if (g === gen) await load(g, t);
      onchanged();
    } catch (err: unknown) {
      showToast("error", errMessage(err));
    } finally {
      if (g === gen) loading = false;
    }
  }

  $effect(() => {
    const t = target;
    untrack(() => {
      gen++;
      detail = null;
      error = "";
      metadata = "{}";
      loading = false;
      if (t !== null) void load(gen, t);
    });
  });
</script>

<Sheet open={target !== null} title="Vector details" description={target?.namespace ?? ""} {onclose} data-testid="vector-detail-sheet">
  {#if target !== null}
    <div class="flex flex-col gap-5" data-testid="vector-detail">
      {#if loading && detail === null}
        <div data-testid="vector-detail-loading"><Skeleton lines={3} label="Reading the vector" /></div>
      {/if}
      {#if error !== ""}
        <p class="text-sm text-wax-fg" role="alert" data-testid="vector-detail-error">Could not load vector: {error}</p>
      {/if}
      <dl class="grid grid-cols-[auto_1fr] gap-x-6 gap-y-2 text-sm" data-testid="vector-detail-meta">
        <dt class="text-lichen">ID</dt>
        <dd class="font-mono text-bone" data-testid="vector-detail-id">{target.id}</dd>
        {#if detail}
          <dt class="text-lichen">Dimensions</dt>
          <dd class="font-mono text-bone tabular-nums">{detail.vector?.length ?? 0}</dd>
          <dt class="text-lichen">Version</dt>
          <dd class="font-mono text-bone tabular-nums" data-testid="vector-detail-version">{detail.version}</dd>
          <dt class="text-lichen">Created</dt>
          <dd class="font-mono text-bone tabular-nums" data-testid="vector-detail-created">{detail.createdAt}</dd>
          <dt class="text-lichen">Updated</dt>
          <dd class="font-mono text-bone tabular-nums" data-testid="vector-detail-updated">{detail.updatedAt}</dd>
        {/if}
      </dl>

      {#if detail}
        <section class="flex flex-col gap-2" aria-labelledby="vec-detail-values-h">
          <h3 id="vec-detail-values-h" class="text-sm font-semibold text-bone">Values</h3>
          <pre class="max-h-48 overflow-auto rounded-sm bg-basalt p-2 font-mono text-xs whitespace-pre-wrap text-bone" data-testid="vector-detail-values">{detail.vector?.join(", ") ?? ""}</pre>
        </section>
      {/if}

      <section class="flex flex-col gap-2" aria-labelledby="vec-detail-md-h">
        <h3 id="vec-detail-md-h" class="text-sm font-semibold text-bone">Metadata</h3>
        {#if detail}
          <pre class="rounded-sm bg-basalt p-2 font-mono text-xs whitespace-pre-wrap text-bone" data-testid="vector-detail-metadata-json">{JSON.stringify(detail.metadata ?? {}, null, 2)}</pre>
        {/if}
          <Field label="Edit metadata" hint="A JSON object; it replaces the stored metadata.">
            {#snippet control(a)}
              <textarea
                {...a}
                rows="5"
                class="w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone hover:border-lichen focus-visible:border-verdigris"
                bind:value={metadata}
                data-testid="vector-detail-metadata-input"
              ></textarea>
            {/snippet}
          </Field>
          <div>
            <!-- Disabled until getVector of this target succeeds; save() refuses too. -->
            <Button
              variant="primary"
              size="sm"
              busy={loading && detail !== null}
              disabled={detail === null}
              onclick={() => void save()}
              data-testid="vector-detail-save-metadata">Save metadata</Button
            >
          </div>
      </section>
    </div>
  {/if}
  {#snippet footer()}
    <Button variant="danger" icon={Trash2} disabled={target === null} onclick={() => target !== null && ondelete(target.id)}>Delete</Button>
    <Button onclick={onclose}>Close</Button>
  {/snippet}
</Sheet>
