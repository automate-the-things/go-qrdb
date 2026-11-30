<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  IconButton: an icon-only button. `label` is required: it is the button's
  accessible name and its tooltip.
-->
<script lang="ts">
  import type { HTMLButtonAttributes } from "svelte/elements";
  import type { IconComponent } from "./types.ts";

  let {
    icon,
    label,
    variant = "ghost",
    size = "md",
    pressed,
    type = "button",
    class: extra = "",
    ...rest
  }: Omit<HTMLButtonAttributes, "type" | "children"> & {
    icon: IconComponent;
    label: string;
    variant?: "ghost" | "secondary" | "danger";
    size?: "sm" | "md";
    pressed?: boolean;
    type?: "button" | "submit" | "reset";
  } = $props();

  const variants = {
    ghost: "text-lichen hover:bg-bone/8 hover:text-bone",
    secondary: "border border-outline text-bone hover:bg-bone/6",
    danger: "text-wax-fg hover:bg-wax/12",
  };
  const sizes = { sm: "size-7", md: "size-8" };
  const Icon = $derived(icon);
</script>

<button
  {...rest}
  {type}
  aria-label={label}
  title={label}
  aria-pressed={pressed}
  class="inline-flex shrink-0 items-center justify-center rounded-sm transition-colors duration-(--motion-state) disabled:cursor-not-allowed disabled:opacity-50 aria-pressed:bg-verdigris/15 aria-pressed:text-verdigris-fg {variants[
    variant
  ]} {sizes[size]} {extra}"
>
  <Icon class="size-4" aria-hidden="true" />
</button>
