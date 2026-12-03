<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  StatusDot: a small coloured dot and its label. The label is always
  rendered (colour is never the only signal); `hideLabel` keeps it for
  assistive tech only.
-->
<script lang="ts">
  import type { Tone } from "./types.ts";

  let {
    tone = "neutral",
    label,
    hideLabel = false,
    pulse = false,
  }: {
    tone?: Tone;
    label: string;
    hideLabel?: boolean;
    /** Live activity (a running job). Still under reduced motion. */
    pulse?: boolean;
  } = $props();

  const tones: Record<Tone, string> = {
    neutral: "bg-lichen",
    ok: "bg-verdigris",
    warn: "bg-brass",
    danger: "bg-wax",
    info: "bg-series-3",
  };
</script>

<span class="inline-flex items-center gap-1.5 text-sm text-bone" data-tone={tone}>
  <span
    class="size-2 shrink-0 rounded-full {tones[tone]} {pulse ? 'motion-safe:animate-pulse' : ''}"
    aria-hidden="true"
  ></span>
  <span class={hideLabel ? "sr-only" : ""}>{label}</span>
</span>
