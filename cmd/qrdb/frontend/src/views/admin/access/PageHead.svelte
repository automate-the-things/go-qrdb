<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  PageHead: an Access page's header. The title, one sentence on what the page
  is for, and its actions (one primary action, the rest in a More menu).
-->
<script lang="ts">
  import type { Snippet } from "svelte";

  let {
    title,
    description,
    actions,
  }: {
    title: string;
    description: string;
    actions?: Snippet;
  } = $props();
</script>

<header class="mb-6 flex flex-wrap items-start justify-between gap-4">
  <div class="min-w-0 max-w-[80ch]">
    <h1 class="text-2xl leading-tight font-semibold text-bone">{title}</h1>
    <p class="mt-1 text-sm text-lichen">{description}</p>
  </div>
  {#if actions}
    <div class="flex items-center gap-2">{@render actions()}</div>
  {/if}
</header>
