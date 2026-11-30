<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Menu: a button that opens a list of actions (the page header's "More").
  The menu button pattern: Enter, Space or ArrowDown opens it on the first
  item, ArrowUp on the last; the arrow keys, Home and End move; Enter runs
  the item; Escape and Tab close it and focus returns to the button.
-->
<script lang="ts">
  import { EllipsisVertical } from "@lucide/svelte";
  import { tick } from "svelte";
  import type { IconComponent, MenuItem } from "./types.ts";

  let {
    items,
    label = "More",
    icon = EllipsisVertical,
    showLabel = true,
    align = "end",
    "data-testid": testid,
  }: {
    items: readonly MenuItem[];
    /** The button's text, or its accessible name when `showLabel` is off. */
    label?: string;
    icon?: IconComponent;
    showLabel?: boolean;
    align?: "start" | "end";
    "data-testid"?: string;
  } = $props();

  const uid = $props.id();
  let open = $state(false);
  let trigger: HTMLButtonElement | undefined = $state();
  let root: HTMLDivElement | undefined = $state();
  let entries: HTMLButtonElement[] = $state([]);
  const Icon = $derived(icon);

  function enabledIndexes(): number[] {
    return items.flatMap((it, i) => (it.disabled ? [] : [i]));
  }

  async function show(focus: "first" | "last"): Promise<void> {
    open = true;
    await tick();
    const idx = enabledIndexes();
    entries[(focus === "first" ? idx[0] : idx[idx.length - 1]) ?? 0]?.focus();
  }

  function hide(returnFocus: boolean): void {
    open = false;
    if (returnFocus) trigger?.focus();
  }

  function onTriggerKey(event: KeyboardEvent): void {
    if (event.key === "ArrowDown" || event.key === "Enter" || event.key === " ") {
      event.preventDefault();
      void show("first");
    } else if (event.key === "ArrowUp") {
      event.preventDefault();
      void show("last");
    }
  }

  function onMenuKey(event: KeyboardEvent): void {
    const idx = enabledIndexes();
    const at = idx.indexOf(entries.findIndex((e) => e === document.activeElement));
    let to = -1;
    if (event.key === "ArrowDown") to = (at + 1) % idx.length;
    else if (event.key === "ArrowUp") to = (at - 1 + idx.length) % idx.length;
    else if (event.key === "Home") to = 0;
    else if (event.key === "End") to = idx.length - 1;
    else if (event.key === "Escape") {
      event.preventDefault();
      hide(true);
      return;
    } else if (event.key === "Tab") {
      hide(false);
      return;
    }
    if (to < 0) return;
    event.preventDefault();
    entries[idx[to] ?? 0]?.focus();
  }

  function run(item: MenuItem): void {
    hide(true);
    item.onselect();
  }

  function onWindowPointer(event: PointerEvent): void {
    if (open && root && !root.contains(event.target as Node)) hide(false);
  }
</script>

<svelte:window onpointerdown={onWindowPointer} />

<div class="relative inline-block" bind:this={root} data-testid={testid}>
  <button
    bind:this={trigger}
    type="button"
    id="{uid}-button"
    aria-haspopup="menu"
    aria-expanded={open}
    aria-controls="{uid}-menu"
    aria-label={showLabel ? undefined : label}
    title={showLabel ? undefined : label}
    class="inline-flex h-8 items-center gap-2 rounded-sm px-2 text-sm font-medium text-bone transition-colors duration-(--motion-state) hover:bg-bone/8 {showLabel
      ? 'border border-outline px-3'
      : 'w-8 justify-center'}"
    onclick={() => (open ? hide(false) : void show("first"))}
    onkeydown={onTriggerKey}
  >
    <Icon class="size-4" aria-hidden="true" />
    {#if showLabel}{label}{/if}
  </button>

  {#if open}
    <div
      id="{uid}-menu"
      role="menu"
      tabindex="-1"
      aria-labelledby="{uid}-button"
      class="absolute top-full z-50 mt-1 min-w-48 rounded-lg border border-pewter bg-felt p-1 shadow-lg {align ===
      'end'
        ? 'right-0'
        : 'left-0'}"
      onkeydown={onMenuKey}
    >
      {#each items as item, i (item.id)}
        <button
          bind:this={entries[i]}
          type="button"
          role="menuitem"
          tabindex="-1"
          disabled={item.disabled}
          class="flex w-full items-center gap-2 rounded-sm px-2 py-1.5 text-left text-sm transition-colors duration-(--motion-state) hover:bg-bone/8 focus-visible:bg-bone/8 disabled:opacity-50 {item.danger
            ? 'text-wax-fg'
            : 'text-bone'}"
          onclick={() => run(item)}
        >
          {#if item.icon}
            {@const ItemIcon = item.icon}
            <ItemIcon class="size-4" aria-hidden="true" />
          {/if}
          {item.label}
        </button>
      {/each}
    </div>
  {/if}
</div>
