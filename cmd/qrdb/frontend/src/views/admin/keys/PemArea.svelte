<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  A multi-line PEM field (a CSR in, a certificate out) in the data face,
  styled as the ui TextInput. Spread a Field's control attributes onto it.
-->
<script lang="ts">
  import type { HTMLTextareaAttributes } from "svelte/elements";

  let {
    value = $bindable(""),
    rows = 5,
    ...rest
  }: Omit<HTMLTextareaAttributes, "value"> & { value?: string } = $props();
</script>

<textarea
  {...rest}
  {rows}
  bind:value
  spellcheck="false"
  class="w-full min-w-0 rounded-sm border border-outline bg-basalt px-3 py-2 font-mono text-xs leading-tight text-bone transition-colors duration-(--motion-state) placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris read-only:text-lichen disabled:cursor-not-allowed disabled:opacity-50 aria-invalid:border-wax"
></textarea>
