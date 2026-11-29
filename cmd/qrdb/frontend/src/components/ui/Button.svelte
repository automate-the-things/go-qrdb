<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Button: the text is the action ("Unseal", "Activate user").
  primary (verdigris), secondary (outlined), ghost (no chrome) and danger
  (wax, for destructive actions). While `busy` it stays focusable, says so
  to assistive tech, and ignores clicks.
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import type { HTMLButtonAttributes } from "svelte/elements";
  import type { IconComponent } from "./types.ts";

  type Variant = "primary" | "secondary" | "ghost" | "danger";

  let {
    variant = "secondary",
    size = "md",
    type = "button",
    icon,
    busy = false,
    disabled = false,
    onclick,
    children,
    class: extra = "",
    ...rest
  }: Omit<HTMLButtonAttributes, "type" | "children"> & {
    variant?: Variant;
    size?: "sm" | "md";
    type?: "button" | "submit" | "reset";
    icon?: IconComponent | undefined;
    busy?: boolean;
    children: Snippet;
  } = $props();

  const variants: Record<Variant, string> = {
    primary: "bg-verdigris text-on-verdigris hover:brightness-110",
    secondary: "border border-outline text-bone hover:bg-bone/6",
    ghost: "text-bone hover:bg-bone/8",
    danger: "bg-wax text-on-wax hover:brightness-110",
  };
  const sizes = { sm: "h-7 gap-1.5 px-2.5 text-xs", md: "h-8 gap-2 px-3 text-sm" };

  function handleClick(
    event: MouseEvent & { currentTarget: EventTarget & HTMLButtonElement },
  ): void {
    if (busy) {
      event.preventDefault();
      return;
    }
    onclick?.(event);
  }
</script>

<button
  {...rest}
  {type}
  {disabled}
  aria-busy={busy || undefined}
  class="inline-flex shrink-0 items-center justify-center rounded-sm font-medium whitespace-nowrap transition-[background-color,filter,color] duration-(--motion-state) disabled:cursor-not-allowed disabled:opacity-50 {variants[
    variant
  ]} {sizes[size]} {extra}"
  onclick={handleClick}
>
  {#if busy}
    <span
      class="size-3.5 animate-spin rounded-full border-2 border-current border-r-transparent"
      aria-hidden="true"
    ></span>
  {:else if icon}
    {@const Icon = icon}
    <Icon class="size-4" aria-hidden="true" />
  {/if}
  {@render children()}
</button>
