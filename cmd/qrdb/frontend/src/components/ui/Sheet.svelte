<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Sheet: the right side sheet for viewing and editing one item. It is not a
  modal: the list beside it stays in view and usable. Opening moves focus
  into the sheet; Escape or the close button closes it and focus returns to
  where it was. Below 900px it covers the screen. It slides in over 220ms
  (instant under reduced motion).
-->
<script lang="ts">
  import { X } from "@lucide/svelte";
  import { tick, type Snippet } from "svelte";
  import IconButton from "./IconButton.svelte";

  let {
    open = $bindable(false),
    title,
    description = "",
    onclose,
    actions,
    children,
    footer,
    "data-testid": testid = "sheet",
  }: {
    open?: boolean;
    title: string;
    description?: string;
    onclose?: () => void;
    /** Header actions beside the close button (an edit Menu, say). */
    actions?: Snippet;
    children: Snippet;
    footer?: Snippet;
    "data-testid"?: string;
  } = $props();

  const uid = $props.id();
  let panel: HTMLElement | undefined = $state();
  let opener: HTMLElement | null = null;

  $effect(() => {
    if (!open) return;
    opener = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    void tick().then(() => panel?.focus());
    return () => {
      if (opener?.isConnected) opener.focus();
      opener = null;
    };
  });

  function close(): void {
    open = false;
    onclose?.();
  }

  function onkeydown(event: KeyboardEvent): void {
    if (event.key === "Escape") {
      event.stopPropagation();
      close();
    }
  }
</script>

{#if open}
  <div
    bind:this={panel}
    role="dialog"
    aria-modal="false"
    aria-labelledby="{uid}-title"
    aria-describedby={description ? `${uid}-desc` : undefined}
    tabindex="-1"
    data-testid={testid}
    data-sheet
    class="sheet fixed inset-0 z-40 flex flex-col bg-felt shadow-lg outline-none min-[900px]:inset-y-0 min-[900px]:right-0 min-[900px]:left-auto min-[900px]:w-(--sheet-width) min-[900px]:max-w-[calc(100vw-var(--rail-width-collapsed))] min-[900px]:rounded-l-lg min-[900px]:border-l min-[900px]:border-pewter"
    {onkeydown}
  >
    <header class="flex items-start gap-3 border-b border-pewter px-6 py-4">
      <div class="min-w-0 flex-1">
        <h2 id="{uid}-title" class="truncate text-lg font-semibold text-bone">{title}</h2>
        {#if description}
          <p id="{uid}-desc" class="mt-1 text-sm text-lichen">{description}</p>
        {/if}
      </div>
      {#if actions}{@render actions()}{/if}
      <IconButton icon={X} label="Close" onclick={close} data-testid="{testid}-close" />
    </header>
    <div class="min-h-0 flex-1 overflow-y-auto px-6 py-4">
      {@render children()}
    </div>
    {#if footer}
      <footer class="flex items-center justify-end gap-2 border-t border-pewter px-6 py-3">
        {@render footer()}
      </footer>
    {/if}
  </div>
{/if}

<style>
  .sheet {
    animation: sheet-in var(--motion-sheet) var(--ease);
  }

  @keyframes sheet-in {
    from {
      transform: translateX(24px);
      opacity: 0;
    }
    to {
      transform: none;
      opacity: 1;
    }
  }
</style>
