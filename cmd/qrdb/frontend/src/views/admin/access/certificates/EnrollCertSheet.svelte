<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  EnrollCertSheet: bind a bring-your-own certificate to an existing account
  of the caller's tenant. The certificate must chain to one of the tenant's
  trust anchors. Its URL is #/access/certificates?sheet=enroll.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { Button, Field, Sheet, TextInput } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import PemInput from "../PemInput.svelte";

  let {
    client,
    onclose,
    onenrolled,
  }: {
    client: Client;
    onclose: () => void;
    onenrolled: () => void;
  } = $props();

  let open = $state(true);
  let username = $state("");
  let certPEM = $state("");
  let chainPEM = $state("");
  let busy = $state(false);
  let usernameError = $state("");
  let certError = $state("");

  async function enroll(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const user = username.trim();
    usernameError = user === "" ? "Enter the username of an existing account." : "";
    certError = certPEM.trim() === "" ? "Paste the certificate PEM, leaf first." : "";
    if (usernameError !== "" || certError !== "") return;
    busy = true;
    try {
      await client.certs.enrollCert({
        username: user,
        certPEM: certPEM.trim(),
        ...(chainPEM.trim() === "" ? {} : { chainPEM: chainPEM.trim() }),
      });
      showToast("success", `Enrolled a certificate for ${user}`);
      onenrolled();
      close();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The certificate was not enrolled. It must chain to a trust anchor of your tenant."));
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
  title="Enroll certificate"
  description="Bind your own certificate to an account. It must chain to a trust anchor of your tenant."
  onclose={close}
  data-testid="cert-enroll-sheet"
>
  <form id="cert-enroll-form" novalidate class="flex flex-col gap-3" onsubmit={(e) => void enroll(e)}>
    <Field label="Username" required error={usernameError}>
      {#snippet control(a)}
        <TextInput {...a} bind:value={username} oninput={() => (usernameError = "")} data-testid="cert-enroll-username" />
      {/snippet}
    </Field>
    <Field label="Certificate PEM" required hint="The leaf certificate first" error={certError}>
      {#snippet control(a)}
        <PemInput {...a} bind:value={certPEM} oninput={() => (certError = "")} data-testid="cert-enroll-pem" />
      {/snippet}
    </Field>
    <Field label="Chain PEM" hint="Optional intermediates">
      {#snippet control(a)}
        <PemInput {...a} bind:value={chainPEM} data-testid="cert-enroll-chain" />
      {/snippet}
    </Field>
  </form>

  {#snippet footer()}
    <div class="flex w-full justify-end gap-2">
      <Button variant="ghost" onclick={close}>Cancel</Button>
      <Button variant="primary" type="submit" form="cert-enroll-form" {busy} data-testid="cert-enroll-submit">Enroll certificate</Button>
    </div>
  {/snippet}
</Sheet>
