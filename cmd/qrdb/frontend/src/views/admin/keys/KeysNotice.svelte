<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  A one-paragraph notice inside a Keys and seal section: what is true now
  and what to do about it. The tone draws a StatusDot-coloured rule on the
  left; the words carry the meaning, never the colour alone.
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import type { Tone } from "../../../components/ui/types.ts";

  let {
    tone = "info",
    children,
    "data-testid": testid,
  }: {
    tone?: Tone;
    children: Snippet;
    "data-testid"?: string;
  } = $props();

  const rules: Record<Tone, string> = {
    neutral: "border-l-pewter",
    ok: "border-l-verdigris",
    warn: "border-l-brass",
    danger: "border-l-wax",
    info: "border-l-lichen",
  };
</script>

<div
  class="max-w-[80ch] rounded-sm border border-pewter border-l-4 bg-basalt px-3 py-2 text-sm text-bone {rules[tone]}"
  data-testid={testid}
>
  {@render children()}
</div>
