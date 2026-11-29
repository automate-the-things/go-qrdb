<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Timeline: a numbered sequence of steps (a ceremony). Each step says in
  words whether it is done, current, still to come or failed; the marker
  colour repeats that, never replaces it. The current step carries
  aria-current="step". An optional body snippet renders under a step:

    <Timeline label="Initialization ceremony" {steps}>
      {#snippet body(step)}{#if step.id === "sign"}…{/if}{/snippet}
    </Timeline>
-->
<script lang="ts">
  import { Check, X } from "@lucide/svelte";
  import type { Snippet } from "svelte";
  import type { TimelineStep } from "./types.ts";

  let {
    steps,
    label,
    body,
    "data-testid": testid = "timeline",
  }: {
    steps: readonly TimelineStep[];
    /** The sequence's accessible name. */
    label: string;
    body?: Snippet<[TimelineStep]>;
    "data-testid"?: string;
  } = $props();

  const words: Record<TimelineStep["state"], string> = {
    done: "Done",
    current: "In progress",
    pending: "To do",
    failed: "Failed",
  };

  const markers: Record<TimelineStep["state"], string> = {
    done: "border-verdigris bg-verdigris text-on-verdigris",
    current: "border-brass bg-basalt text-brass-fg",
    pending: "border-pewter bg-basalt text-lichen",
    failed: "border-wax bg-wax text-on-wax",
  };
</script>

<ol class="flex flex-col" aria-label={label} data-testid={testid}>
  {#each steps as step, i (step.id)}
    <li
      class="relative flex gap-3 pb-4 last:pb-0"
      aria-current={step.state === "current" ? "step" : undefined}
      data-testid="{testid}-step"
      data-step={step.id}
      data-state={step.state}
    >
      {#if i < steps.length - 1}
        <span class="absolute top-7 bottom-0 left-3 w-px bg-pewter" aria-hidden="true"></span>
      {/if}
      <span
        class="relative z-10 flex size-6 shrink-0 items-center justify-center rounded-full border text-xs font-semibold tabular-nums {markers[
          step.state
        ]}"
        aria-hidden="true"
      >
        {#if step.state === "done"}
          <Check class="size-3.5" />
        {:else if step.state === "failed"}
          <X class="size-3.5" />
        {:else}
          {i + 1}
        {/if}
      </span>
      <div class="flex min-w-0 flex-1 flex-col gap-1 pt-0.5">
        <p class="text-sm font-medium text-bone">
          <span class="sr-only">Step {i + 1}:</span>
          {step.title}
          <span class="ml-2 text-xs font-normal text-lichen">{words[step.state]}</span>
        </p>
        {#if step.description}
          <p class="max-w-[80ch] text-sm text-lichen">{step.description}</p>
        {/if}
        {#if body}
          {@render body(step)}
        {/if}
      </div>
    </li>
  {/each}
</ol>
