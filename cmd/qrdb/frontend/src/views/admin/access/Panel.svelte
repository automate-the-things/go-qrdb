<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Panel: one titled section of an Access page or sheet. A felt surface with a
  pewter border and no shadow; the title is a plain sentence-case heading.
-->
<script lang="ts">
  import type { Snippet } from "svelte";

  let {
    title,
    description = "",
    actions,
    children,
    "data-testid": testid,
  }: {
    title: string;
    description?: string;
    actions?: Snippet;
    children: Snippet;
    "data-testid"?: string;
  } = $props();
</script>

<section class="rounded-lg border border-pewter bg-felt p-4" data-testid={testid}>
  <div class="mb-3 flex flex-wrap items-start justify-between gap-2">
    <div class="min-w-0">
      <h2 class="text-base font-semibold text-bone">{title}</h2>
      {#if description}<p class="mt-0.5 text-sm text-lichen">{description}</p>{/if}
    </div>
    {#if actions}<div class="flex items-center gap-2">{@render actions()}</div>{/if}
  </div>
  {@render children()}
</section>
