<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  ApplyProgress: the embedded server's start-up phases while it is created,
  and the error with Cancel and Retry when a phase fails.
-->
<script lang="ts" module>
  export interface ApplyPhase {
    readonly label: string;
    status: "pending" | "active" | "done" | "error";
  }
</script>

<script lang="ts">
  import { AlertCircle, CheckCircle2, LoaderCircle } from "@lucide/svelte";
  import { Button } from "../../ui/index.ts";

  let {
    phases,
    progress,
    currentLabel,
    error,
    oncancel,
    onretry,
  }: {
    phases: readonly ApplyPhase[];
    /** 0 to 100. */
    progress: number;
    currentLabel: string;
    error: string;
    oncancel: () => void;
    onretry: () => void;
  } = $props();
</script>

<div class="flex flex-col gap-6">
  <div class="flex flex-col gap-2">
    <progress
      aria-label="Creating the server"
      max="100"
      value={progress}
      class="h-2 w-full appearance-none overflow-hidden rounded-full bg-felt [&::-webkit-progress-bar]:bg-felt {error
        ? '[&::-moz-progress-bar]:bg-wax [&::-webkit-progress-value]:bg-wax'
        : '[&::-moz-progress-bar]:bg-verdigris [&::-webkit-progress-value]:bg-verdigris'}"
    ></progress>
    <div class="flex justify-between text-sm">
      <span class="text-lichen">{currentLabel}</span>
      <span class="text-lichen">{progress}%</span>
    </div>
  </div>

  <ol class="flex flex-col gap-2">
    {#each phases as phase (phase.label)}
      <li class="flex items-center gap-3">
        {#if phase.status === "done"}
          <CheckCircle2 class="h-5 w-5 text-verdigris" aria-hidden="true" />
        {:else if phase.status === "active"}
          <LoaderCircle class="h-5 w-5 animate-spin text-verdigris" aria-hidden="true" />
        {:else if phase.status === "error"}
          <AlertCircle class="h-5 w-5 text-wax-fg" aria-hidden="true" />
        {:else}
          <span class="h-5 w-5 rounded-full border-2 border-pewter" aria-hidden="true"></span>
        {/if}
        <span
          class="text-sm {phase.status === 'error'
            ? 'text-wax-fg'
            : phase.status === 'pending'
              ? 'text-lichen'
              : 'text-bone'}"
        >
          {phase.label}
        </span>
      </li>
    {/each}
  </ol>

  {#if error}
    <p role="alert" class="flex items-start gap-2 rounded-md border border-wax p-3 text-sm text-bone">
      <AlertCircle class="h-4 w-4 shrink-0" aria-hidden="true" />
      {error}
    </p>
    <div class="flex justify-center gap-2">
      <Button variant="ghost" onclick={oncancel}>Cancel</Button>
      <Button variant="primary" onclick={onretry}>Retry</Button>
    </div>
  {/if}
</div>
