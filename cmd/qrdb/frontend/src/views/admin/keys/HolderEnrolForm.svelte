<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Enrol one holder (a share holder or a recovery holder) from its CSR. The
  server signs the CSR and returns the holder certificate; the holder's key
  never enters this page. `prefix` names the test ids ("so" or "ro").
-->
<script lang="ts">
  import type { HolderRole } from "@qrdb/sdk";
  import { Copy, Download } from "@lucide/svelte";
  import { Button, Field, Select, TextInput } from "../../../components/ui/index.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import KeysNotice from "./KeysNotice.svelte";
  import PemArea from "./PemArea.svelte";

  let {
    prefix,
    placeholder,
    filename,
    register,
  }: {
    prefix: "so" | "ro";
    /** The username placeholder. */
    placeholder: string;
    /** The download name of the issued certificate. */
    filename: string;
    /** Enrols the holder; resolves to the issued certificate and role. */
    register: (req: { username: string; role: HolderRole; csrPem: string }) => Promise<{ certPem: string; role: string }>;
  } = $props();

  const roles = [
    { value: "so", label: "Security Officer" },
    { value: "custodian", label: "Key custodian" },
  ];

  let username = $state("");
  let role = $state("so");
  let csr = $state("");
  let busy = $state(false);
  let error = $state("");
  let certPem = $state("");
  let copied = $state(false);

  async function submit(): Promise<void> {
    const name = username.trim();
    const pem = csr.trim();
    if (name === "") {
      error = "Enter the holder's username.";
      return;
    }
    if (pem === "") {
      error = "Paste the holder's CSR in PEM form.";
      return;
    }
    busy = true;
    error = "";
    certPem = "";
    copied = false;
    try {
      const resp = await register({ username: name, role: role as HolderRole, csrPem: pem });
      certPem = resp.certPem;
      username = "";
      csr = "";
      showToast("success", `Enrolled ${name} as ${resp.role}`);
    } catch (err: unknown) {
      error = err instanceof Error ? err.message : "The holder could not be enrolled";
    } finally {
      busy = false;
    }
  }

  async function copy(): Promise<void> {
    try {
      await navigator.clipboard.writeText(certPem);
      copied = true;
    } catch {
      showToast("error", "The certificate could not be copied. Select it and copy it by hand.");
    }
  }

  function download(): void {
    const url = URL.createObjectURL(new Blob([certPem], { type: "application/x-pem-file" }));
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    a.click();
    URL.revokeObjectURL(url);
  }
</script>

<form
  class="flex max-w-xl flex-col gap-3 border-t border-pewter pt-3"
  onsubmit={(e) => {
    e.preventDefault();
    void submit();
  }}
>
  <div class="grid grid-cols-2 gap-3">
    <Field label="Username" required>
      {#snippet control(c)}
        <TextInput {...c} mono autocomplete="off" {placeholder} bind:value={username} data-testid="{prefix}-username-input" />
      {/snippet}
    </Field>
    <Field label="Role">
      {#snippet control(c)}
        <Select {...c} options={roles} bind:value={role} data-testid="{prefix}-role-select" />
      {/snippet}
    </Field>
  </div>
  <Field label="CSR (PEM)" hint="Generated offline by the holder; only the public key is sent." required>
    {#snippet control(c)}
      <PemArea {...c} rows={5} placeholder="-----BEGIN CERTIFICATE REQUEST-----" bind:value={csr} data-testid="{prefix}-csr-input" />
    {/snippet}
  </Field>

  {#if error}
    <KeysNotice tone="danger" data-testid="{prefix}-reg-error">{error}</KeysNotice>
  {/if}

  <div class="flex justify-end">
    <Button
      type="submit"
      variant="primary"
      size="sm"
      {busy}
      disabled={busy || username.trim() === "" || csr.trim() === ""}
      data-testid="{prefix}-register-btn"
    >
      Enrol
    </Button>
  </div>
</form>

{#if certPem}
  <div class="flex max-w-xl flex-col gap-2">
    <div class="flex items-center justify-between">
      <h3 class="text-sm font-semibold text-bone">Issued certificate</h3>
      <div class="flex gap-2">
        <Button variant="ghost" size="sm" icon={Copy} onclick={() => void copy()} data-testid="{prefix}-copy-cert-btn">
          {copied ? "Copied" : "Copy"}
        </Button>
        <Button variant="ghost" size="sm" icon={Download} onclick={download} data-testid="{prefix}-download-cert-btn">
          Download
        </Button>
      </div>
    </div>
    <PemArea readonly rows={6} value={certPem} data-testid="{prefix}-reg-cert-output" />
  </div>
{/if}
