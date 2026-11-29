<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Rewrap one ciphertext to the tenant's current key version. A side sheet
  with its own deep link (#/keys/seal?sheet=rewrap). The ciphertext and the
  associated data are base64, as the server returned them.
-->
<script lang="ts">
  import type { Client, TenantDEKRewrapResult } from "@qrdb/sdk";
  import { Copy } from "@lucide/svelte";
  import { Button, Field, Sheet, TextInput } from "../../../components/ui/index.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import PemArea from "./PemArea.svelte";

  let { client, tenant, open, onclose }: { client: Client; tenant: string; open: boolean; onclose: () => void } = $props();

  let ciphertext = $state("");
  let aad = $state("");
  let busy = $state(false);
  let result = $state<TenantDEKRewrapResult | null>(null);

  async function rewrap(): Promise<void> {
    if (ciphertext.trim() === "") {
      showToast("warning", "Paste the ciphertext to rewrap.");
      return;
    }
    busy = true;
    result = null;
    try {
      result = await client.tenants.dekRewrap({
        ciphertext: ciphertext.trim(),
        ...(aad.trim() === "" ? {} : { aad: aad.trim() }),
        ...(tenant === "" ? {} : { tenantId: tenant }),
      });
      showToast(
        "success",
        result.fromVersion === result.toVersion
          ? `Already on version ${result.toVersion}`
          : `Rewrapped from version ${result.fromVersion} to ${result.toVersion}`,
      );
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The ciphertext could not be rewrapped");
    } finally {
      busy = false;
    }
  }

  async function copy(): Promise<void> {
    if (result === null) return;
    try {
      await navigator.clipboard.writeText(result.ciphertext);
      showToast("success", "Ciphertext copied");
    } catch {
      showToast("error", "The ciphertext could not be copied. Select it and copy it by hand.");
    }
  }
</script>

<Sheet
  {open}
  {onclose}
  title="Rewrap a ciphertext"
  description="Re-seals one ciphertext under the tenant's current key version, so an older version can be retired."
  data-testid="rewrap-sheet"
>
  <form
    class="flex flex-col gap-3"
    onsubmit={(e) => {
      e.preventDefault();
      void rewrap();
    }}
  >
    <Field label="Ciphertext (base64)" required>
      {#snippet control(c)}
        <PemArea {...c} rows={5} bind:value={ciphertext} placeholder="AAAA…" data-testid="rewrap-ciphertext" />
      {/snippet}
    </Field>
    <Field label="Associated data (base64)" hint="The AAD it was sealed with; leave empty when none.">
      {#snippet control(c)}
        <TextInput {...c} autocomplete="off" bind:value={aad} data-testid="rewrap-aad" />
      {/snippet}
    </Field>
    <div class="flex justify-end">
      <Button type="submit" variant="primary" size="sm" {busy} disabled={busy} data-testid="rewrap-submit">Rewrap</Button>
    </div>
  </form>

  {#if result !== null}
    <div class="mt-4 flex flex-col gap-2 border-t border-pewter pt-3" data-testid="rewrap-result">
      <div class="flex items-center justify-between">
        <h3 class="text-sm font-semibold text-bone">Version {result.toVersion} ciphertext</h3>
        <Button variant="ghost" size="sm" icon={Copy} onclick={() => void copy()}>Copy</Button>
      </div>
      <pre class="overflow-x-auto rounded-sm border border-pewter bg-basalt p-2 font-mono text-xs break-all whitespace-pre-wrap text-bone">{result.ciphertext}</pre>
    </div>
  {/if}
</Sheet>
