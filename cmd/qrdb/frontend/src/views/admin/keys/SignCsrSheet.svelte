<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Sign a holder CSR through the ceremony CA under the Security Officer PIN.
  A side sheet with its own deep link (#/keys/seal?sheet=sign-csr).
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { Copy } from "@lucide/svelte";
  import { Button, Field, Select, Sheet, TextInput } from "../../../components/ui/index.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import PemArea from "./PemArea.svelte";

  let { client, open, onclose }: { client: Client; open: boolean; onclose: () => void } = $props();

  const roles = [
    { value: "so", label: "Security Officer" },
    { value: "custodian", label: "Custodian" },
  ];

  let username = $state("");
  let soPin = $state("");
  let pem = $state("");
  let role = $state("so");
  let busy = $state(false);
  let certPem = $state("");

  async function sign(): Promise<void> {
    if (username.trim() === "" || soPin === "" || pem.trim() === "") {
      showToast("warning", "Enter the username, the SO PIN and the CSR.");
      return;
    }
    busy = true;
    certPem = "";
    try {
      const res = await client.ceremony.signCSR({ username: username.trim(), soPin, csrPem: pem, role });
      certPem = res.certPem;
      soPin = "";
      showToast("success", "CSR signed");
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The CSR could not be signed");
    } finally {
      busy = false;
    }
  }

  async function copyCert(): Promise<void> {
    try {
      await navigator.clipboard.writeText(certPem);
      showToast("success", "Certificate copied");
    } catch {
      showToast("error", "The certificate could not be copied. Select it and copy it by hand.");
    }
  }
</script>

<Sheet
  {open}
  {onclose}
  title="Sign a CSR"
  description="Issues a holder certificate (Security Officer or custodian) from the ceremony CA under the SO PIN."
  data-testid="csr-sheet"
>
  <form
    class="flex flex-col gap-3"
    onsubmit={(e) => {
      e.preventDefault();
      void sign();
    }}
  >
    <Field label="Username" required>
      {#snippet control(c)}
        <TextInput {...c} autocomplete="off" bind:value={username} data-testid="csr-username" />
      {/snippet}
    </Field>
    <Field label="Security Officer PIN" required>
      {#snippet control(c)}
        <TextInput {...c} type="password" autocomplete="off" bind:value={soPin} data-testid="csr-so-pin" />
      {/snippet}
    </Field>
    <Field label="Role">
      {#snippet control(c)}
        <Select {...c} options={roles} bind:value={role} data-testid="csr-role" />
      {/snippet}
    </Field>
    <Field label="CSR (PEM)" hint="The holder's public key, generated offline." required>
      {#snippet control(c)}
        <PemArea {...c} rows={6} bind:value={pem} placeholder="-----BEGIN CERTIFICATE REQUEST-----" data-testid="csr-pem" />
      {/snippet}
    </Field>
    <div class="flex justify-end">
      <Button type="submit" variant="primary" size="sm" {busy} disabled={busy} data-testid="csr-sign-btn">Sign CSR</Button>
    </div>
  </form>

  {#if certPem}
    <div class="mt-4 flex flex-col gap-2 border-t border-pewter pt-3" data-testid="csr-cert">
      <div class="flex items-center justify-between">
        <h3 class="text-sm font-semibold text-bone">Issued certificate</h3>
        <Button variant="ghost" size="sm" icon={Copy} onclick={() => void copyCert()} data-testid="csr-cert-copy">Copy</Button>
      </div>
      <pre class="overflow-x-auto rounded-sm border border-pewter bg-basalt p-2 font-mono text-xs text-bone" data-testid="csr-cert-pem">{certPem}</pre>
    </div>
  {/if}
</Sheet>
