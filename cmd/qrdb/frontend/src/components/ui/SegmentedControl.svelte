<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  SegmentedControl: one choice out of a few, side by side (a radio group).
  Tab reaches the chosen segment; the arrow keys, Home and End move the
  choice.
-->
<script lang="ts">
  import type { Option } from "./types.ts";

  let {
    value = $bindable(""),
    options,
    label,
    size = "md",
    onchange,
    "data-testid": testid,
  }: {
    value?: string;
    options: readonly Option[];
    /** The group's accessible name. */
    label: string;
    size?: "sm" | "md";
    onchange?: (value: string) => void;
    "data-testid"?: string;
  } = $props();

  let buttons: HTMLButtonElement[] = $state([]);
  const enabled = $derived(options.filter((o) => !o.disabled));
  const sizes = { sm: "h-6 px-2 text-xs", md: "h-7 px-3 text-sm" };

  function choose(next: string): void {
    if (next === value) return;
    value = next;
    onchange?.(next);
  }

  function onkeydown(event: KeyboardEvent): void {
    const at = enabled.findIndex((o) => o.value === value);
    let to = -1;
    if (event.key === "ArrowRight" || event.key === "ArrowDown") to = (at + 1) % enabled.length;
    else if (event.key === "ArrowLeft" || event.key === "ArrowUp")
      to = (at - 1 + enabled.length) % enabled.length;
    else if (event.key === "Home") to = 0;
    else if (event.key === "End") to = enabled.length - 1;
    if (to < 0) return;
    event.preventDefault();
    const next = enabled[to];
    if (!next) return;
    choose(next.value);
    buttons[options.indexOf(next)]?.focus();
  }
</script>

<div
  role="radiogroup"
  aria-label={label}
  data-testid={testid}
  tabindex="-1"
  class="inline-flex items-center gap-0.5 rounded-sm border border-pewter bg-basalt p-0.5"
  {onkeydown}
>
  {#each options as option, i (option.value)}
    {@const checked = option.value === value}
    <button
      bind:this={buttons[i]}
      type="button"
      role="radio"
      aria-checked={checked}
      disabled={option.disabled}
      tabindex={checked || (!value && i === 0) ? 0 : -1}
      class="inline-flex items-center gap-1.5 rounded-xs font-medium transition-colors duration-(--motion-state) disabled:opacity-50 {checked
        ? 'bg-felt text-bone ring-1 ring-pewter'
        : 'text-lichen hover:text-bone'} {sizes[size]}"
      onclick={() => choose(option.value)}
    >
      {#if option.icon}
        {@const Icon = option.icon}
        <Icon class="size-3.5" aria-hidden="true" />
      {/if}
      {option.label}
    </button>
  {/each}
</div>
