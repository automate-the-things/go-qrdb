<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TextInput: a single-line input. `mono` sets the data face, for values that
  are code or identifiers (keys, hashes, revisions). Use inside a Field for
  its label.
-->
<script lang="ts">
  import type { HTMLInputAttributes } from "svelte/elements";

  let {
    value = $bindable(""),
    type = "text",
    mono = false,
    size = "md",
    class: extra = "",
    ...rest
  }: Omit<HTMLInputAttributes, "value" | "size"> & {
    value?: string;
    type?: "text" | "search" | "email" | "password" | "url" | "number" | "tel" | "date" | "datetime-local";
    mono?: boolean;
    size?: "sm" | "md";
  } = $props();

  const sizes = { sm: "h-7 px-2 text-xs", md: "h-8 px-3 text-sm" };
</script>

<input
  {...rest}
  {type}
  bind:value
  class="w-full min-w-0 rounded-sm border border-outline bg-basalt text-bone transition-colors duration-(--motion-state) placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris disabled:cursor-not-allowed disabled:opacity-50 aria-invalid:border-wax {mono
    ? 'font-mono'
    : ''} {sizes[size]} {extra}"
/>
