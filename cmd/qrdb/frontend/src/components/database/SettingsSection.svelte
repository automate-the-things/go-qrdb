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

  SettingsSection.svelte
  ======================
  One section of a database's settings: a heading, what it sets, its fields,
  the first validation error, a save button and the outcome of the last
  save. With no onsave it is a read-only section (no form, no button).
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import { Button } from "../ui/index.ts";
  import type { Outcome } from "./settings-validation.ts";

  let {
    testid,
    title,
    description = "",
    error = "",
    saveLabel = "Save",
    saving = false,
    outcome = null,
    onsave,
    children,
  }: {
    testid: string;
    title: string;
    description?: string;
    error?: string;
    saveLabel?: string;
    saving?: boolean;
    outcome?: Outcome;
    onsave?: () => Promise<void>;
    children: Snippet;
  } = $props();

  const headingId = $props.id();

  function submit(e: SubmitEvent): void {
    e.preventDefault();
    if (error === "" && onsave !== undefined) void onsave();
  }
</script>

{#snippet body()}
  <h3 id={headingId} class="text-sm font-semibold text-bone">{title}</h3>
  {#if description}
    <p class="text-sm text-lichen">{description}</p>
  {/if}
  {@render children()}
  {#if error !== ""}
    <p class="text-xs text-wax-fg" data-testid="validation-error">{error}</p>
  {/if}
  {#if onsave !== undefined}
    <div>
      <Button type="submit" variant="primary" size="sm" busy={saving} disabled={saving || error !== ""}>{saveLabel}</Button>
    </div>
  {/if}
  {#if outcome !== null}
    <div
      class="rounded-lg border p-2 text-sm text-bone {outcome.kind === 'success'
        ? 'border-verdigris/40 bg-verdigris/10'
        : 'border-wax/40 bg-wax/10'}"
      role={outcome.kind === "success" ? "status" : "alert"}
      data-testid="outcome-{outcome.kind}"
    >
      {outcome.message}
    </div>
  {/if}
{/snippet}

{#if onsave !== undefined}
  <form class="space-y-3 rounded-lg border border-pewter bg-felt p-4" aria-labelledby={headingId} data-testid={testid} onsubmit={submit}>
    {@render body()}
  </form>
{:else}
  <section class="space-y-3 rounded-lg border border-pewter bg-felt p-4" aria-labelledby={headingId} data-testid={testid}>
    {@render body()}
  </section>
{/if}
