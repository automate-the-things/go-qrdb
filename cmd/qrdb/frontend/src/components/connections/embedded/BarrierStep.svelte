<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  BarrierStep: the server-level encryption barrier (none, a passphrase, or a
  Shamir M-of-N split) and the values that mode needs.
-->
<script lang="ts">
  import { AlertCircle } from "@lucide/svelte";
  import { Field, TextInput } from "../../ui/index.ts";
  import ChoiceCards from "./ChoiceCards.svelte";
  import type { Choice } from "./ChoiceCards.svelte";

  type Mode = "none" | "passphrase" | "shamir";

  let {
    mode = $bindable(),
    passphrase = $bindable(),
    passphraseConfirm = $bindable(),
    threshold = $bindable(),
    shares = $bindable(),
    validationError,
  }: {
    mode: Mode;
    passphrase: string;
    passphraseConfirm: string;
    threshold: number;
    shares: number;
    validationError: string | null;
  } = $props();

  const modes: readonly Choice<Mode>[] = [
    { value: "none", label: "None", description: "No barrier. Data is stored unencrypted on disk." },
    { value: "passphrase", label: "Passphrase", description: "One passphrase protects the barrier." },
    {
      value: "shamir",
      label: "Shamir (M-of-N)",
      description: "The key is split across holders. Any M of the N shares unseal it.",
    },
  ];

  const numberInput =
    "h-8 w-full rounded-sm border border-outline bg-basalt px-3 text-sm text-bone hover:border-lichen focus-visible:border-verdigris";
</script>

<div class="flex flex-col gap-4">
  <p class="text-sm text-lichen">
    Choose the server's encryption barrier. It protects every database on this server at rest.
  </p>

  <ChoiceCards label="Barrier mode" options={modes} columns={3} bind:value={mode} />

  {#if mode === "none"}
    <p role="alert" class="flex items-start gap-2 rounded-md border border-brass p-3 text-sm text-bone">
      <AlertCircle class="h-4 w-4 shrink-0" aria-hidden="true" />
      Without a barrier all data is stored in plaintext on disk. Use this only for development data that is not sensitive.
    </p>
  {:else if mode === "passphrase"}
    <div class="flex flex-col gap-3">
      <Field id="emb-passphrase" label="Passphrase">
        {#snippet control(a)}
          <TextInput {...a} type="password" placeholder="Enter a passphrase" bind:value={passphrase} />
        {/snippet}
      </Field>
      <Field id="emb-passphrase-confirm" label="Confirm passphrase">
        {#snippet control(a)}
          <TextInput {...a} type="password" placeholder="Enter it again" bind:value={passphraseConfirm} />
        {/snippet}
      </Field>
    </div>
  {:else}
    <div class="flex flex-col gap-4 rounded-md border border-pewter p-4">
      <p role="status" class="text-sm text-bone">
        The key is split into <strong>N</strong> shares, and any <strong>M</strong> of them rebuild it.
        Give the shares to different operators.
      </p>
      <div class="grid grid-cols-2 gap-4">
        <Field id="emb-shamir-threshold" label="Shares required (M)">
          {#snippet control(a)}
            <input {...a} type="number" min="1" max="10" class={numberInput} bind:value={threshold} />
          {/snippet}
        </Field>
        <Field id="emb-shamir-total" label="Total shares (N)">
          {#snippet control(a)}
            <input {...a} type="number" min="1" max="10" class={numberInput} bind:value={shares} />
          {/snippet}
        </Field>
      </div>
      {#if threshold > 0 && shares >= threshold}
        <p class="text-xs text-lichen">
          A {threshold}-of-{shares} scheme. It tolerates the loss of {shares - threshold}
          share{shares - threshold !== 1 ? "s" : ""}.
        </p>
      {/if}
    </div>
  {/if}

  {#if validationError !== null}
    <p role="alert" class="flex items-start gap-2 rounded-md border border-wax p-3 text-sm text-bone">
      <AlertCircle class="h-4 w-4 shrink-0" aria-hidden="true" />
      {validationError}
    </p>
  {/if}
</div>
