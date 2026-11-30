<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Skeleton: placeholder blocks while a page loads. `lines` text lines, or a
  block of `height` (a Tailwind size class, e.g. "h-24"). The group is one
  busy region with the label "Loading" for assistive tech; the blocks are
  hidden from it. The shimmer stops under reduced motion.
-->
<script lang="ts">
  let {
    lines = 3,
    height = "",
    label = "Loading",
  }: {
    lines?: number;
    height?: string;
    label?: string;
  } = $props();

  const widths = ["w-full", "w-11/12", "w-4/5", "w-2/3"];
</script>

<div role="status" aria-busy="true" aria-label={label} class="flex flex-col gap-2">
  {#if height}
    <div
      class="rounded-lg bg-pewter/60 motion-safe:animate-pulse {height}"
      aria-hidden="true"
    ></div>
  {:else}
    {#each Array.from({ length: lines }, (_, i) => i) as i (i)}
      <div
        class="h-3.5 rounded-sm bg-pewter/60 motion-safe:animate-pulse {widths[i % widths.length]}"
        aria-hidden="true"
      ></div>
    {/each}
  {/if}
</div>
