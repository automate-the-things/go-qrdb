<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  One section of a Keys and seal page: a felt panel with a title, one
  sentence on what it is for, and its body (docs/gui/design.md, Space, shape,
  depth: panels 8px, no shadow).
-->
<script lang="ts">
  import type { Snippet } from "svelte";

  let {
    title,
    description = "",
    children,
    "data-testid": testid,
  }: {
    title: string;
    description?: string;
    children: Snippet;
    "data-testid"?: string;
  } = $props();

  const headingId = $props.id();
</script>

<section
  class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4"
  aria-labelledby={headingId}
  data-testid={testid}
>
  <header class="flex flex-col gap-1">
    <h2 id={headingId} class="text-base font-semibold text-bone">{title}</h2>
    {#if description !== ""}
      <p class="max-w-[80ch] text-sm text-lichen">{description}</p>
    {/if}
  </header>
  {@render children()}
</section>
