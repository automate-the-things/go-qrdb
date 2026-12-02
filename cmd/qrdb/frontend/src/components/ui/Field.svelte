<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Field: a label, the control, a hint and an error. The control snippet
  receives the ids to wire up, so the label names the control and the hint
  and error describe it:

    <Field label="Tenant name" hint="Lower case, 3 to 32 characters" {error}>
      {#snippet control(a)}<TextInput {...a} bind:value={name} />{/snippet}
    </Field>

  An error says what happened and how to fix it.
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import type { FieldControl } from "./types.ts";

  let {
    label,
    hint = "",
    error = "",
    required = false,
    id: idProp,
    control,
  }: {
    label: string;
    hint?: string;
    error?: string;
    required?: boolean;
    id?: string;
    control: Snippet<[FieldControl]>;
  } = $props();

  const uid = $props.id();
  const id = $derived(idProp ?? uid);
  const hintId = $derived(`${id}-hint`);
  const errorId = $derived(`${id}-error`);
  const describedby = $derived(
    [hint ? hintId : "", error ? errorId : ""].filter(Boolean).join(" ") || undefined,
  );
</script>

<div class="flex flex-col gap-1">
  <label for={id} class="text-sm font-medium text-bone">
    {label}
    {#if required}<span class="text-lichen" aria-hidden="true">(required)</span>{/if}
  </label>
  {@render control({
    id,
    "aria-describedby": describedby,
    "aria-invalid": error ? true : undefined,
    required,
  })}
  {#if hint}
    <p id={hintId} class="text-xs text-lichen">{hint}</p>
  {/if}
  {#if error}
    <p id={errorId} class="text-xs text-wax-fg" role="alert">{error}</p>
  {/if}
</div>
