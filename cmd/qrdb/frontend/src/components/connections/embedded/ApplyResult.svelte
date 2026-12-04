<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  ApplyResult: ceremony.initialize's result for the embedded server. The
  admin certificate and, for Shamir, every holder's certificate, issued
  together in the one call. Share-free: no admin key ever appears here (see
  CeremonyBinding.Initialize), only the path it was saved to.
-->
<script lang="ts">
  import type { CeremonyHolderCertificate } from "@qrdb/sdk";
  import { CheckCircle2, AlertCircle, Copy, Download } from "@lucide/svelte";
  import { Button, IconButton } from "../../ui/index.ts";

  let {
    threshold,
    shareCount,
    adminCertPem,
    adminKeyPath,
    credentialSource,
    holders,
    onack,
  }: {
    threshold: number;
    /** 0 when the barrier is not Shamir. */
    shareCount: number;
    adminCertPem: string;
    /** Set only when the admin key was generated here. */
    adminKeyPath: string;
    credentialSource: string;
    holders: readonly CeremonyHolderCertificate[];
    onack: () => void;
  } = $props();

  async function copyText(text: string): Promise<void> {
    try {
      await navigator.clipboard.writeText(text);
    } catch {
      // Clipboard access can be denied; the text stays selectable.
    }
  }

  function downloadText(text: string, filename: string): void {
    const blob = new Blob([text], { type: "application/x-pem-file" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    a.click();
    URL.revokeObjectURL(url);
  }

  const pem = "w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-xs leading-tight text-bone";
</script>

<div class="flex flex-col gap-4" data-testid="embedded-ceremony-result">
  <p role="alert" class="flex items-start gap-2 rounded-md border border-verdigris p-3 text-sm text-bone">
    <CheckCircle2 class="h-4 w-4 shrink-0" aria-hidden="true" />
    <span>
      Server initialized{#if shareCount > 0}
        with a <strong>{threshold}-of-{shareCount}</strong> Shamir scheme. Each holder claims their sealed envelope,
        once, with their own keys from the qrdb CLI (<span class="font-mono">qrdb barrier officer claim</span>) or the
        desktop app. No share is ever displayed here.{:else}.{/if}
    </span>
  </p>

  <section class="flex flex-col gap-2" aria-labelledby="emb-admin-cert-heading">
    <div class="flex items-center justify-between">
      <h3 id="emb-admin-cert-heading" class="text-sm font-medium text-bone">
        Admin certificate (source: {credentialSource})
      </h3>
      <div class="flex gap-1">
        <IconButton icon={Copy} size="sm" label="Copy admin certificate" onclick={() => copyText(adminCertPem)} data-testid="copy-admin-cert-btn" />
        <IconButton icon={Download} size="sm" label="Download admin certificate" onclick={() => downloadText(adminCertPem, "admin-cert.pem")} data-testid="download-admin-cert-btn" />
      </div>
    </div>
    <textarea class={pem} rows={4} readonly aria-labelledby="emb-admin-cert-heading" value={adminCertPem} data-testid="admin-cert-pem-issued"></textarea>
  </section>

  {#if adminKeyPath}
    <p role="alert" class="flex items-start gap-2 rounded-md border border-brass p-3 text-sm text-bone" data-testid="admin-key-saved-notice">
      <AlertCircle class="h-4 w-4 shrink-0" aria-hidden="true" />
      <span>
        The generated admin private key was saved to
        <span class="font-mono" data-testid="admin-key-path">{adminKeyPath}</span>
        on this machine. It is returned exactly once and is never shown on this page; this is dev/test/evaluation ONLY.
      </span>
    </p>
  {/if}

  {#if holders.length > 0}
    <section class="flex flex-col gap-2" aria-labelledby="emb-holder-certs-heading">
      <h3 id="emb-holder-certs-heading" class="text-sm font-medium text-bone">Holder certificates</h3>
      <ul class="flex flex-col gap-2">
        {#each holders as holder (holder.username)}
          <li class="flex flex-col gap-2 rounded-md border border-pewter bg-felt p-3">
            <div class="flex items-center justify-between">
              <span class="font-mono text-sm text-bone">{holder.username} ({holder.role})</span>
              <div class="flex gap-1">
                <IconButton icon={Copy} size="sm" label={`Copy ${holder.username}'s certificate`} onclick={() => copyText(holder.certPem)} data-testid={`copy-holder-cert-${holder.username}`} />
                <IconButton icon={Download} size="sm" label={`Download ${holder.username}'s certificate`} onclick={() => downloadText(holder.certPem, `holder-${holder.username}-cert.pem`)} data-testid={`download-holder-cert-${holder.username}`} />
              </div>
            </div>
            <textarea class={pem} rows={3} readonly aria-label={`${holder.username}'s certificate`} value={holder.certPem} data-testid={`holder-cert-${holder.username}`}></textarea>
          </li>
        {/each}
      </ul>
    </section>
  {/if}

  <div class="flex justify-end">
    <Button variant="primary" onclick={onack} data-testid="embedded-apply-ack-btn">Continue to server</Button>
  </div>
</div>
