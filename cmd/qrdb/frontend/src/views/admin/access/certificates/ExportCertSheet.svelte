<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  ExportCertSheet: bundle a certificate and its private key into a PKCS#12
  file under a passphrase, for a browser or OS key store. Its URL is
  #/access/certificates?sheet=export.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { Download } from "@lucide/svelte";
  import { Button, Field, Sheet, TextInput } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import PemInput from "../PemInput.svelte";
  import { download, fromBase64 } from "./certs.ts";

  let { client, onclose }: { client: Client; onclose: () => void } = $props();

  let open = $state(true);
  let certPEM = $state("");
  let keyPEM = $state("");
  let passphrase = $state("");
  let busy = $state(false);
  let errors = $state({ cert: "", key: "", passphrase: "" });
  let pkcs12 = $state("");

  async function exportP12(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    errors = {
      cert: certPEM.trim() === "" ? "Paste the certificate PEM." : "",
      key: keyPEM.trim() === "" ? "Paste the private key PEM." : "",
      passphrase: passphrase.trim() === "" ? "Enter a passphrase to protect the file." : "",
    };
    if (errors.cert !== "" || errors.key !== "" || errors.passphrase !== "") return;
    busy = true;
    try {
      const resp = await client.certs.export({ certPEM: certPEM.trim(), keyPEM: keyPEM.trim(), passphrase: passphrase.trim() });
      pkcs12 = resp.pkcs12;
      showToast("success", "Exported PKCS#12");
    } catch (err: unknown) {
      showToast("error", errorText(err, "The PKCS#12 was not exported. Check that the key matches the certificate."));
    } finally {
      busy = false;
    }
  }

  function close(): void {
    open = false;
    onclose();
  }
</script>

<Sheet
  bind:open
  title="Export PKCS#12"
  description="Bundle a certificate and its key into one passphrase-protected file."
  onclose={close}
  data-testid="cert-export-sheet"
>
  {#if pkcs12 !== ""}
    <div class="flex flex-col gap-3" data-testid="cert-exported">
      <Field label="PKCS#12 (base64)">
        {#snippet control(a)}
          <PemInput {...a} readonly rows={10} value={pkcs12} data-testid="cert-exported-p12" />
        {/snippet}
      </Field>
      <div>
        <Button size="sm" icon={Download} onclick={() => download("certificate.p12", fromBase64(pkcs12), "application/x-pkcs12")}>
          Download .p12
        </Button>
      </div>
    </div>
  {:else}
    <form id="cert-export-form" novalidate class="flex flex-col gap-3" onsubmit={(e) => void exportP12(e)}>
      <Field label="Certificate PEM" required error={errors.cert}>
        {#snippet control(a)}
          <PemInput {...a} bind:value={certPEM} rows={5} oninput={() => (errors.cert = "")} data-testid="cert-export-pem" />
        {/snippet}
      </Field>
      <Field label="Private key PEM" required error={errors.key}>
        {#snippet control(a)}
          <PemInput {...a} bind:value={keyPEM} rows={5} oninput={() => (errors.key = "")} data-testid="cert-export-key" />
        {/snippet}
      </Field>
      <Field label="Passphrase" required error={errors.passphrase}>
        {#snippet control(a)}
          <TextInput {...a} type="password" bind:value={passphrase} oninput={() => (errors.passphrase = "")} data-testid="cert-export-passphrase" />
        {/snippet}
      </Field>
    </form>
  {/if}

  {#snippet footer()}
    <div class="flex w-full justify-end gap-2">
      {#if pkcs12 !== ""}
        <Button variant="primary" onclick={close} data-testid="cert-export-done">Done</Button>
      {:else}
        <Button variant="ghost" onclick={close}>Cancel</Button>
        <Button variant="primary" type="submit" form="cert-export-form" {busy} data-testid="cert-export-submit">Export PKCS#12</Button>
      {/if}
    </div>
  {/snippet}
</Sheet>
