<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Signet: the seal state of whatever is in scope (docs/gui/design.md,
  Direction).
    unsealed  a verdigris ring with an open centre;
    sealed    a wax-red filled disc;
    ceremony  a ring in arcs, one per share of the threshold, the received
              ones drawn in brass (2 of 3 arcs: two shares in, one to go);
    unknown   a dashed pewter ring, while the status loads.
  With `onclick` it is a button (the context bar opens the seal sheet);
  without, an image. Either way its name says the state in words. The arcs
  filling is the UI's one unprompted motion, and it stops under reduced
  motion.
-->
<script lang="ts">
  import type { SealMark } from "./types.ts";

  let {
    mark,
    size = 24,
    scope = "",
    onclick,
    "data-testid": testid = "signet",
  }: {
    mark: SealMark;
    size?: number;
    /** What is in scope, for the accessible name: "node", "tenant acme". */
    scope?: string;
    onclick?: () => void;
    "data-testid"?: string;
  } = $props();

  const R = 9;
  const C = 2 * Math.PI * R;
  const GAP_DEG = 14;

  const total = $derived(mark.state === "ceremony" ? Math.max(1, Math.floor(mark.threshold)) : 0);
  const received = $derived(
    mark.state === "ceremony" ? Math.min(total, Math.max(0, Math.floor(mark.received))) : 0,
  );
  const segDeg = $derived(total > 0 ? 360 / total : 360);
  const segLen = $derived(total > 1 ? (C * (segDeg - GAP_DEG)) / 360 : C);

  const words = $derived.by(() => {
    switch (mark.state) {
      case "unsealed":
        return "Unsealed";
      case "sealed":
        return "Sealed";
      case "ceremony":
        return `Unseal in progress, ${received} of ${total} shares received`;
      default:
        return "Seal state unknown";
    }
  });
  const name = $derived(scope ? `${words} (${scope})` : words);
</script>

{#snippet glyph()}
  <svg
    width={size}
    height={size}
    viewBox="0 0 24 24"
    aria-hidden="true"
    class="signet block"
    data-state={mark.state}
  >
    {#if mark.state === "sealed"}
      <circle cx="12" cy="12" r="10" class="fill-wax" />
      <circle cx="12" cy="12" r="6.5" fill="none" class="stroke-on-wax/35" stroke-width="1" />
    {:else if mark.state === "unsealed"}
      <circle cx="12" cy="12" r={R} fill="none" class="stroke-verdigris" stroke-width="2.5" />
    {:else if mark.state === "ceremony"}
      {#each Array.from({ length: total }, (_, i) => i) as i (i)}
        <circle
          cx="12"
          cy="12"
          r={R}
          fill="none"
          stroke-width="2.5"
          stroke-linecap="round"
          stroke-dasharray="{segLen} {C}"
          transform="rotate({-90 + i * segDeg + (total > 1 ? GAP_DEG / 2 : 0)} 12 12)"
          class="arc {i < received ? 'stroke-brass' : 'stroke-pewter'}"
          data-received={i < received}
        />
      {/each}
    {:else}
      <circle
        cx="12"
        cy="12"
        r={R}
        fill="none"
        class="stroke-pewter"
        stroke-width="2"
        stroke-dasharray="3 3"
      />
    {/if}
  </svg>
{/snippet}

{#if onclick}
  <button
    type="button"
    class="inline-flex items-center justify-center rounded-full p-1 transition-colors duration-(--motion-state) hover:bg-bone/8"
    aria-label={name}
    title={name}
    data-testid={testid}
    data-state={mark.state}
    {onclick}
  >
    {@render glyph()}
  </button>
{:else}
  <span
    role="img"
    class="inline-flex items-center justify-center"
    aria-label={name}
    title={name}
    data-testid={testid}
    data-state={mark.state}
  >
    {@render glyph()}
  </span>
{/if}

<style>
  .arc {
    transition: stroke var(--motion-sheet) var(--ease);
  }

  @media (prefers-reduced-motion: no-preference) {
    .arc[data-received="true"] {
      animation: arc-fill 600ms var(--ease);
    }
  }

  @keyframes arc-fill {
    from {
      stroke-opacity: 0;
    }
    to {
      stroke-opacity: 1;
    }
  }
</style>
