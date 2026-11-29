<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  IssueCertSheet: issue a client certificate for an existing account of the
  caller's tenant, signed by the tenant's CA. A pasted CSR keeps the key off
  this machine; on desktop a blank CSR generates the key pair locally, and
  the server never sees it. Its URL is #/access/certificates?sheet=issue.
-->
<script lang="ts">
  import type { Client, EnrolledCert, IssuedCertWithKey } from "@qrdb/sdk";
  import { isDesktop } from "@qrdb/sdk";
  import { Download } from "@lucide/svelte";
  import { Button, Field, Sheet, TextInput } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import PemInput from "../PemInput.svelte";
  import { download } from "./certs.ts";

  let {
    client,
    onclose,
    onissued,
  }: {
    client: Client;
    onclose: () => void;
    onissued: () => void;
  } = $props();

  const desktop = isDesktop();

  let open = $state(true);
  let username = $state("");
  let csr = $state("");
  let ttl = $state("8760h");
  let busy = $state(false);
  let usernameError = $state("");
  let csrError = $state("");
  let issued = $state<EnrolledCert | IssuedCertWithKey | null>(null);
  let issuedFor = $state("");

  const keyPEM = $derived(issued !== null && "keyPEM" in issued && typeof issued.keyPEM === "string" ? issued.keyPEM : "");

  async function issue(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const user = username.trim();
    usernameError = user === "" ? "Enter the username of an existing account." : "";
    csrError = csr.trim() === "" && !desktop ? "Paste a CSR. Generating a key here is for the desktop app only." : "";
    if (usernameError !== "" || csrError !== "") return;
    busy = true;
    try {
      issued =
        csr.trim() === ""
          ? await client.certs.issueCertWithLocalKey(user, ttl.trim())
          : await client.certs.issueCert({ username: user, csrPEM: csr.trim(), ttl: ttl.trim() });
      issuedFor = user;
      showToast("success", `Issued a certificate for ${user}`);
      onissued();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The certificate was not issued. Check the username and CSR, then try again."));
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
  title="Issue certificate"
  description="Issue a client certificate for an existing account of your tenant."
  onclose={close}
  data-testid="cert-issue-sheet"
>
  {#if issued}
    <div class="flex flex-col gap-3" data-testid="cert-issued">
      <Field label="Certificate PEM">
        {#snippet control(a)}
          <PemInput {...a} readonly rows={8} value={issued?.certPEM ?? ""} data-testid="cert-issued-pem" />
        {/snippet}
      </Field>
      <div>
        <Button size="sm" icon={Download} onclick={() => download(`${issuedFor}.crt`, issued?.certPEM ?? "")}>Download certificate</Button>
      </div>
      {#if keyPEM !== ""}
        <p class="text-sm text-brass">This private key was generated here and is shown once. Save it now.</p>
        <Field label="Private key PEM">
          {#snippet control(a)}
            <PemInput {...a} readonly rows={8} value={keyPEM} data-testid="cert-issued-key" />
          {/snippet}
        </Field>
        <div>
          <Button size="sm" icon={Download} onclick={() => download(`${issuedFor}.key`, keyPEM)}>Download key</Button>
        </div>
      {/if}
    </div>
  {:else}
    <form id="cert-issue-form" novalidate class="flex flex-col gap-3" onsubmit={(e) => void issue(e)}>
      <Field label="Username" required error={usernameError}>
        {#snippet control(a)}
          <TextInput {...a} bind:value={username} oninput={() => (usernameError = "")} data-testid="cert-issue-username" />
        {/snippet}
      </Field>
      <Field
        label="CSR PEM"
        hint={desktop ? "Leave blank to generate a key pair on this machine" : "Required: the key stays with whoever made the CSR"}
        error={csrError}
      >
        {#snippet control(a)}
          <PemInput {...a} bind:value={csr} rows={5} oninput={() => (csrError = "")} data-testid="cert-issue-csr" />
        {/snippet}
      </Field>
      <Field label="Validity" hint="A Go duration, for example 8760h for a year">
        {#snippet control(a)}
          <TextInput {...a} mono bind:value={ttl} data-testid="cert-issue-ttl" />
        {/snippet}
      </Field>
    </form>
  {/if}

  {#snippet footer()}
    <div class="flex w-full justify-end gap-2">
      {#if issued}
        <Button variant="primary" onclick={close} data-testid="cert-issue-done">Done</Button>
      {:else}
        <Button variant="ghost" onclick={close}>Cancel</Button>
        <Button variant="primary" type="submit" form="cert-issue-form" {busy} data-testid="cert-issue-submit">Issue certificate</Button>
      {/if}
    </div>
  {/snippet}
</Sheet>
