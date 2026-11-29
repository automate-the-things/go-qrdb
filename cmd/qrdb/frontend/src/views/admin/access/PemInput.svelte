<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  PemInput: a multi-line field for pasted PEM (certificates, CSRs, chains).
  It wears the same tokens as the ui TextInput, in the data face. Use inside a
  Field for its label.
-->
<script lang="ts">
  import type { HTMLTextareaAttributes } from "svelte/elements";

  let {
    value = $bindable(""),
    rows = 6,
    ...rest
  }: Omit<HTMLTextareaAttributes, "value"> & { value?: string } = $props();
</script>

<textarea
  {...rest}
  {rows}
  bind:value
  spellcheck="false"
  class="w-full min-w-0 rounded-sm border border-outline bg-basalt px-3 py-2 font-mono text-xs text-bone transition-colors duration-(--motion-state) placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris disabled:cursor-not-allowed disabled:opacity-50 aria-invalid:border-wax"
></textarea>
