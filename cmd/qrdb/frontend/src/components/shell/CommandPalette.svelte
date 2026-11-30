<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  The command palette (Ctrl-K, or Cmd-K on a Mac): go to any page of the
  active server, open a database, or run a shell command, by typing part of
  its name. The listbox follows the WAI-ARIA combobox pattern: the arrows
  move the active option, Enter runs it, Escape closes the palette and focus
  returns to where it was.
-->
<script lang="ts">
  import { tick } from "svelte";
  import { Search } from "@lucide/svelte";
  import type { Command } from "./nav.ts";

  let {
    open = $bindable(false),
    commands,
  }: {
    open?: boolean;
    commands: readonly Command[];
  } = $props();

  const uid = $props.id();
  let query = $state("");
  let active = $state(0);
  let input: HTMLInputElement | undefined = $state();
  let returnFocus: HTMLElement | null = null;

  const matches = $derived.by(() => {
    const q = query.trim().toLowerCase();
    if (q === "") return commands;
    return commands.filter(
      (c) => c.label.toLowerCase().includes(q) || c.group.toLowerCase().includes(q),
    );
  });

  $effect(() => {
    // A new query starts at the first match.
    void query;
    active = 0;
  });

  $effect(() => {
    if (!open) return;
    returnFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    query = "";
    void tick().then(() => input?.focus());
  });

  function close(): void {
    open = false;
    const el = returnFocus;
    returnFocus = null;
    void tick().then(() => el?.focus());
  }

  function run(cmd: Command | undefined): void {
    if (cmd === undefined) return;
    open = false;
    returnFocus = null;
    cmd.run();
  }

  function onWindowKey(event: KeyboardEvent): void {
    if ((event.ctrlKey || event.metaKey) && !event.altKey && event.key.toLowerCase() === "k") {
      event.preventDefault();
      if (open) close();
      else open = true;
    }
  }

  function onInputKey(event: KeyboardEvent): void {
    const n = matches.length;
    switch (event.key) {
      case "ArrowDown":
        event.preventDefault();
        if (n > 0) active = (active + 1) % n;
        break;
      case "ArrowUp":
        event.preventDefault();
        if (n > 0) active = (active - 1 + n) % n;
        break;
      case "Home":
        event.preventDefault();
        active = 0;
        break;
      case "End":
        event.preventDefault();
        active = Math.max(0, n - 1);
        break;
      case "Enter":
        event.preventDefault();
        run(matches[active]);
        break;
      case "Escape":
        event.preventDefault();
        close();
        break;
    }
  }

  $effect(() => {
    if (!open) return;
    document.getElementById(`${uid}-opt-${active}`)?.scrollIntoView({ block: "nearest" });
  });
</script>

<svelte:window onkeydown={onWindowKey} />

{#if open}
  <button
    type="button"
    class="fixed inset-0 z-50 cursor-default bg-(--scrim)"
    aria-label="Close command palette"
    tabindex="-1"
    onclick={close}
  ></button>
  <div
    role="dialog"
    aria-label="Command palette"
    class="fixed top-[12vh] left-1/2 z-50 flex w-[min(36rem,calc(100vw-2rem))] -translate-x-1/2 flex-col overflow-hidden rounded-lg border border-pewter bg-felt text-bone shadow-lg"
    data-testid="command-palette"
  >
    <div class="flex items-center gap-2 border-b border-pewter px-3">
      <Search class="size-4 shrink-0 text-lichen" aria-hidden="true" />
      <input
        bind:this={input}
        bind:value={query}
        type="text"
        role="combobox"
        aria-label="Go to"
        aria-expanded="true"
        aria-controls="{uid}-list"
        aria-autocomplete="list"
        aria-activedescendant={matches.length > 0 ? `${uid}-opt-${active}` : undefined}
        placeholder="Go to a page, a database or a command"
        autocomplete="off"
        spellcheck="false"
        class="h-11 flex-1 bg-transparent text-sm text-bone outline-none placeholder:text-lichen"
        onkeydown={onInputKey}
        data-testid="command-palette-input"
      />
    </div>
    <ul id="{uid}-list" role="listbox" aria-label="Results" class="max-h-80 overflow-y-auto p-1">
      {#each matches as cmd, i (cmd.id)}
        {@const Icon = cmd.icon}
        <li
          id="{uid}-opt-{i}"
          role="option"
          aria-selected={i === active}
          class="flex cursor-pointer items-center gap-2 rounded-sm px-2 py-1.5 text-sm {i === active
            ? 'bg-bone/8 text-bone'
            : 'text-lichen'}"
          onpointermove={() => (active = i)}
          onclick={() => run(cmd)}
          onkeydown={() => {}}
          data-testid="command-palette-option"
        >
          {#if Icon}<Icon class="size-4 shrink-0" aria-hidden="true" />{/if}
          <span class="flex-1 truncate">{cmd.label}</span>
          <span class="text-xs text-lichen">{cmd.group}</span>
        </li>
      {:else}
        <li class="px-2 py-6 text-center text-sm text-lichen" role="presentation">
          Nothing matches
        </li>
      {/each}
    </ul>
  </div>
{/if}
