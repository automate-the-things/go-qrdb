<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  CertSheet: one issued certificate, by serial. Its record, the time it has
  left, and Revoke (the page asks first). Its URL is
  #/access/certificates?sheet=<serial>.
-->
<script lang="ts">
  import type { CertRecord } from "@qrdb/sdk";
  import { Ban } from "@lucide/svelte";
  import { Button, Sheet, StatusDot } from "../../../../components/ui";
  import { certStatus, formatDate, statusTone, validityRemaining } from "./certs.ts";

  let {
    serial,
    cert,
    loading,
    onclose,
    onrevoke,
  }: {
    serial: string;
    cert: CertRecord | null;
    loading: boolean;
    onclose: () => void;
    onrevoke: (serial: string, username: string) => void;
  } = $props();

  let open = $state(true);
  const status = $derived(cert === null ? null : certStatus(cert));

  function close(): void {
    open = false;
    onclose();
  }
</script>

<Sheet bind:open title="Certificate {serial}" description="An issued client certificate." onclose={close} data-testid="cert-sheet">
  {#if cert !== null && status !== null}
    <dl class="grid grid-cols-[max-content_1fr] gap-x-6 gap-y-2 text-sm" data-testid="cert-detail">
      <dt class="text-lichen">Serial</dt>
      <dd class="font-mono break-all text-bone">{cert.serial}</dd>
      <dt class="text-lichen">Username</dt>
      <dd class="text-bone">{cert.username}</dd>
      <dt class="text-lichen">Tenant</dt>
      <dd class="text-bone">{cert.tenantID}</dd>
      <dt class="text-lichen">Issued</dt>
      <dd class="tabular text-bone" title={cert.issuedAt}>{formatDate(cert.issuedAt)}</dd>
      <dt class="text-lichen">Expires</dt>
      <dd class="tabular text-bone" title={cert.expiresAt}>{formatDate(cert.expiresAt)}</dd>
      <dt class="text-lichen">Validity remaining</dt>
      <dd class="tabular text-bone">{cert.revoked ? "None, revoked" : validityRemaining(cert.expiresAt)}</dd>
      <dt class="text-lichen">Status</dt>
      <dd><StatusDot tone={statusTone(status)} label={status} /></dd>
    </dl>
  {:else if loading}
    <p class="text-sm text-lichen">Loading the certificate.</p>
  {:else}
    <p class="text-sm text-lichen" data-testid="cert-missing">
      No certificate with serial <span class="font-mono">{serial}</span> is listed for this tenant. Pick another tenant
      or close this sheet.
    </p>
  {/if}

  {#snippet footer()}
    <div class="flex w-full justify-end gap-2">
      <Button variant="ghost" onclick={close}>Close</Button>
      {#if cert !== null && !cert.revoked}
        <Button variant="danger" icon={Ban} onclick={() => onrevoke(cert.serial, cert.username)} data-testid="cert-revoke">
          Revoke certificate
        </Button>
      {/if}
    </div>
  {/snippet}
</Sheet>
