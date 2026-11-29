<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  The seal state of the node barrier in words: sealed or not, initialized or
  not, and the M of N share scheme.
-->
<script lang="ts">
  import { Skeleton, StatusDot } from "../../../components/ui/index.ts";
  import { sealStore } from "$stores/seal.svelte.ts";

  let { loading, configured }: { loading: boolean; configured: boolean } = $props();
</script>

<dl
  class="grid grid-cols-2 gap-4 rounded-lg border border-pewter bg-felt p-4 tabular-nums md:grid-cols-4"
  data-testid="seal-status"
>
  <div class="flex flex-col gap-1">
    <dt class="text-xs text-lichen">Seal state</dt>
    <dd>
      {#if loading}
        <Skeleton lines={1} label="Reading the seal state" />
      {:else if !configured}
        <span data-testid="seal-status-not-configured">
          <StatusDot tone="neutral" label="Not configured" />
        </span>
      {:else}
        <StatusDot tone={sealStore.sealed ? "danger" : "ok"} label={sealStore.sealed ? "Sealed" : "Unsealed"} />
      {/if}
    </dd>
  </div>
  <div class="flex flex-col gap-1">
    <dt class="text-xs text-lichen">Initialized</dt>
    <dd>
      <StatusDot tone={sealStore.initialized ? "ok" : "neutral"} label={sealStore.initialized ? "Yes" : "No"} />
    </dd>
  </div>
  <div class="flex flex-col gap-1">
    <dt class="text-xs text-lichen">Threshold (holders to unseal)</dt>
    <dd class="text-bone">{sealStore.sharesRequired}</dd>
  </div>
  <div class="flex flex-col gap-1">
    <dt class="text-xs text-lichen">Total shares</dt>
    <dd class="text-bone">{sealStore.sharesTotal}</dd>
  </div>
</dl>
