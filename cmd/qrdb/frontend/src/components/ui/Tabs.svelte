<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Tabs: a tablist and the active tab's panel. The arrow keys, Home and End
  move between tabs (automatic activation); Tab moves into the panel.

    <Tabs label="Database tools" tabs={tools} bind:value={tool}>
      {#snippet panel(id)}...{/snippet}
    </Tabs>
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import type { Option } from "./types.ts";

  type Tab = Option & { readonly badge?: string | number };

  let {
    value = $bindable(""),
    tabs,
    label,
    onchange,
    panel,
  }: {
    value?: string;
    tabs: readonly Tab[];
    /** The tablist's accessible name. */
    label: string;
    onchange?: (value: string) => void;
    panel?: Snippet<[string]>;
  } = $props();

  const uid = $props.id();
  let buttons: HTMLButtonElement[] = $state([]);
  const enabled = $derived(tabs.filter((t) => !t.disabled));

  function select(next: string): void {
    if (next === value) return;
    value = next;
    onchange?.(next);
  }

  function onkeydown(event: KeyboardEvent): void {
    const at = enabled.findIndex((t) => t.value === value);
    let to = -1;
    if (event.key === "ArrowRight") to = (at + 1) % enabled.length;
    else if (event.key === "ArrowLeft") to = (at - 1 + enabled.length) % enabled.length;
    else if (event.key === "Home") to = 0;
    else if (event.key === "End") to = enabled.length - 1;
    if (to < 0) return;
    event.preventDefault();
    const next = enabled[to];
    if (!next) return;
    select(next.value);
    buttons[tabs.indexOf(next)]?.focus();
  }
</script>

<div class="flex min-w-0 flex-col">
  <div
    role="tablist"
    aria-label={label}
    tabindex="-1"
    class="flex items-center gap-1 overflow-x-auto border-b border-pewter"
    {onkeydown}
  >
    {#each tabs as tab, i (tab.value)}
      {@const selected = tab.value === value}
      <button
        bind:this={buttons[i]}
        type="button"
        role="tab"
        id="{uid}-tab-{tab.value}"
        aria-selected={selected}
        aria-controls="{uid}-panel-{tab.value}"
        tabindex={selected ? 0 : -1}
        disabled={tab.disabled}
        class="-mb-px inline-flex h-9 items-center gap-2 border-b-2 px-3 text-sm font-medium whitespace-nowrap transition-colors duration-(--motion-state) disabled:opacity-50 {selected
          ? 'border-verdigris text-bone'
          : 'border-transparent text-lichen hover:text-bone'}"
        onclick={() => select(tab.value)}
      >
        {#if tab.icon}
          {@const Icon = tab.icon}
          <Icon class="size-4" aria-hidden="true" />
        {/if}
        {tab.label}
        {#if tab.badge !== undefined}
          <span class="rounded-full bg-pewter px-1.5 text-xs text-bone tabular-nums"
            >{tab.badge}</span
          >
        {/if}
      </button>
    {/each}
  </div>
  {#if panel && value}
    <div
      role="tabpanel"
      id="{uid}-panel-{value}"
      aria-labelledby="{uid}-tab-{value}"
      tabindex="0"
      class="min-w-0 pt-4"
    >
      {@render panel(value)}
    </div>
  {/if}
</div>
