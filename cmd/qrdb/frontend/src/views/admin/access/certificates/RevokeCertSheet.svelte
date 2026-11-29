<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  RevokeCertSheet: revoke a certificate by its serial, for one not in the
  list (issued elsewhere, or by another tenant filter). The page asks first.
  Its URL is #/access/certificates?sheet=revoke.
-->
<script lang="ts">
  import { Button, Field, Sheet, TextInput } from "../../../../components/ui";

  let { onclose, onrevoke }: { onclose: () => void; onrevoke: (serial: string, username: string) => void } = $props();

  let open = $state(true);
  let serial = $state("");
  let serialError = $state("");

  function submit(event: SubmitEvent): void {
    event.preventDefault();
    if (serial.trim() === "") {
      serialError = "Enter the serial of the certificate to revoke.";
      return;
    }
    onrevoke(serial.trim(), "");
  }

  function close(): void {
    open = false;
    onclose();
  }
</script>

<Sheet
  bind:open
  title="Revoke by serial"
  description="Revoke a certificate the list does not show. Servers reject it from then on."
  onclose={close}
  data-testid="cert-revoke-sheet"
>
  <form id="cert-revoke-form" novalidate class="flex flex-col gap-3" onsubmit={submit}>
    <Field label="Serial" required hint="As printed by the CLI or shown in the certificate" error={serialError}>
      {#snippet control(a)}
        <TextInput {...a} mono bind:value={serial} oninput={() => (serialError = "")} data-testid="cert-revoke-serial" />
      {/snippet}
    </Field>
  </form>

  {#snippet footer()}
    <div class="flex w-full justify-end gap-2">
      <Button variant="ghost" onclick={close}>Cancel</Button>
      <Button variant="danger" type="submit" form="cert-revoke-form" data-testid="cert-revoke-submit">Revoke certificate</Button>
    </div>
  {/snippet}
</Sheet>
