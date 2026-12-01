<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Select: a native select over a list of options, so the keyboard and
  screen-reader behaviour are the platform's. Use inside a Field.
  `onchange` gets the new value after the bound `value` holds it, so a
  caller reading the bound state sees the pick, not the previous one.
-->
<script lang="ts">
  import { ChevronDown } from "@lucide/svelte";
  import type { HTMLSelectAttributes } from "svelte/elements";
  import type { Option } from "./types.ts";

  let {
    value = $bindable(""),
    options,
    placeholder = "",
    size = "md",
    class: extra = "",
    onchange,
    ...rest
  }: Omit<HTMLSelectAttributes, "value" | "size" | "onchange"> & {
    value?: string;
    onchange?: (value: string) => void;
    options: readonly Option[];
    placeholder?: string;
    size?: "sm" | "md";
  } = $props();

  function change(e: Event & { currentTarget: HTMLSelectElement }): void {
    value = e.currentTarget.value;
    onchange?.(value);
  }

  const sizes = { sm: "h-7 pl-2 pr-7 text-xs", md: "h-8 pl-3 pr-8 text-sm" };
</script>

<div class="relative w-full min-w-0 {extra}">
  <select
    {...rest}
    bind:value
    onchange={change}
    class="w-full appearance-none rounded-sm border border-outline bg-basalt text-bone transition-colors duration-(--motion-state) hover:border-lichen focus-visible:border-verdigris disabled:cursor-not-allowed disabled:opacity-50 aria-invalid:border-wax {sizes[
      size
    ]}"
  >
    {#if placeholder}
      <option value="" disabled>{placeholder}</option>
    {/if}
    {#each options as option (option.value)}
      <option value={option.value} disabled={option.disabled}>{option.label}</option>
    {/each}
  </select>
  <ChevronDown
    class="pointer-events-none absolute top-1/2 right-2 size-4 -translate-y-1/2 text-lichen"
    aria-hidden="true"
  />
</div>
