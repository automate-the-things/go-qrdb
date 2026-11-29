<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  CertificatesPage: the client certificates issued for a tenant (or all
  tenants). Select one to open its sheet. Issue is the primary action; enroll,
  export PKCS#12 and revoke by serial are in More. Revoke always asks first.
  Deep links: #/access/certificates?sheet=<serial>, ?sheet=issue, ?sheet=enroll,
  ?sheet=export, ?sheet=revoke.
-->
<script lang="ts">
  import type { CertRecord, Client } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Ban, FileKey, Plus, RefreshCw, ShieldCheck, Upload } from "@lucide/svelte";
  import {
    Button,
    ConfirmDialog,
    EmptyState,
    Field,
    Menu,
    Select,
    StatusDot,
    Table,
    type Column,
    type Option,
  } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { identityStore } from "$stores/identity.svelte.ts";
  import { closeSheet, openSheet, routerStore } from "../../../../lib/router/router.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import { tenantFilterOptions } from "../tenantOptions.ts";
  import PageHead from "../PageHead.svelte";
  import { certStatus, formatDate, statusTone } from "./certs.ts";
  import CertSheet from "./CertSheet.svelte";
  import EnrollCertSheet from "./EnrollCertSheet.svelte";
  import ExportCertSheet from "./ExportCertSheet.svelte";
  import IssueCertSheet from "./IssueCertSheet.svelte";
  import RevokeCertSheet from "./RevokeCertSheet.svelte";

  let { client }: { client: Client } = $props();

  const ACTION_SHEETS = new Set(["issue", "enroll", "export", "revoke"]);

  let tenantFilter = $state(identityStore.tenantId || "");
  let tenantOptions: Option[] = $state([{ value: "", label: "All tenants" }]);
  let certs: CertRecord[] = $state([]);
  let loading = $state(true);
  let error = $state("");

  let revokeTarget = $state<{ serial: string; username: string } | null>(null);
  let confirmOpen = $state(false);
  let revoking = $state(false);

  const columns: readonly Column<CertRecord>[] = [
    { id: "serial", label: "Serial", sortable: true, mono: true },
    { id: "username", label: "Username", sortable: true },
    { id: "tenantID", label: "Tenant", sortable: true },
    { id: "issuedAt", label: "Issued", sortable: true },
    { id: "expiresAt", label: "Expires", sortable: true },
    { id: "status", label: "Status", sortable: true, value: (c) => certStatus(c) },
  ];

  const sheet = $derived(routerStore.sheet);
  const sheetCert = $derived(certs.find((c) => c.serial === sheet) ?? null);

  async function load(): Promise<void> {
    loading = true;
    try {
      const resp = await client.certs.list(tenantFilter);
      certs = [...(resp.certs ?? [])].sort((a, b) => b.issuedAt.localeCompare(a.issuedAt));
      error = "";
    } catch (err: unknown) {
      error = errorText(err, "The certificates did not load. Check the connection and refresh.");
    } finally {
      loading = false;
    }
  }

  function askRevoke(serial: string, username: string): void {
    revokeTarget = { serial, username };
    confirmOpen = true;
  }

  async function revoke(): Promise<void> {
    if (revokeTarget === null) return;
    const { serial } = revokeTarget;
    revoking = true;
    try {
      await client.certs.revoke(serial);
      showToast("success", `Revoked certificate ${serial}`);
      confirmOpen = false;
      revokeTarget = null;
      closeSheet();
      await load();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The certificate was not revoked. Check the serial and try again."));
    } finally {
      revoking = false;
    }
  }

  const revokeMessage = $derived(
    revokeTarget === null
      ? ""
      : `Revoke certificate ${revokeTarget.serial}${revokeTarget.username ? ` of ${revokeTarget.username}` : ""}. ` +
          "Servers reject it from now on, and it cannot be made valid again.",
  );

  onMount(() => {
    void tenantFilterOptions(client).then((o) => (tenantOptions = o));
    void load();
  });
</script>

<PageHead title="Certificates" description="The mTLS client certificates that let accounts sign in.">
  {#snippet actions()}
    <Button variant="ghost" icon={RefreshCw} busy={loading} onclick={() => void load()} data-testid="certs-refresh">Refresh</Button>
    <Menu
      items={[
        { id: "enroll", label: "Enroll certificate", icon: Upload, onselect: () => openSheet("enroll") },
        { id: "export", label: "Export PKCS#12", icon: FileKey, onselect: () => openSheet("export") },
        { id: "revoke", label: "Revoke by serial", icon: Ban, onselect: () => openSheet("revoke") },
      ]}
      data-testid="certs-more"
    />
    <Button variant="primary" icon={Plus} onclick={() => openSheet("issue")} data-testid="certs-issue">Issue certificate</Button>
  {/snippet}
</PageHead>

<div class="flex flex-col gap-4">
  <div class="md:w-56">
    <Field label="Tenant">
      {#snippet control(a)}
        <Select {...a} bind:value={tenantFilter} options={tenantOptions} onchange={() => void load()} data-testid="certs-tenant" />
      {/snippet}
    </Field>
  </div>

  {#if error !== ""}
    <p class="text-sm text-wax" role="alert" data-testid="certs-error">{error}</p>
  {:else if !loading && certs.length === 0}
    <EmptyState
      icon={ShieldCheck}
      title="No certificates issued"
      description="Issue a certificate so an account can sign in over mTLS."
      actionLabel="Issue certificate"
      onaction={() => openSheet("issue")}
      data-testid="certs-empty"
    />
  {:else}
    <Table
      {columns}
      rows={certs}
      rowkey={(c) => c.serial}
      caption="Certificates"
      filterable
      pageSize={25}
      onrowclick={(c) => openSheet(c.serial)}
      data-testid="certs-table"
    >
      {#snippet cell(c, col)}
        {#if col.id === "serial"}
          <span class="font-mono">{c.serial}</span>
        {:else if col.id === "username"}
          {c.username}
        {:else if col.id === "tenantID"}
          {c.tenantID}
        {:else if col.id === "issuedAt"}
          <span class="tabular text-lichen">{formatDate(c.issuedAt)}</span>
        {:else if col.id === "expiresAt"}
          <span class="tabular text-lichen">{formatDate(c.expiresAt)}</span>
        {:else}
          {@const s = certStatus(c)}
          <StatusDot tone={statusTone(s)} label={s} />
        {/if}
      {/snippet}
      {#snippet empty()}No certificate matches. Clear the filter to see them all.{/snippet}
    </Table>
  {/if}
</div>

{#if sheet !== ""}
  {#key sheet}
    {#if sheet === "issue"}
      <IssueCertSheet {client} onclose={closeSheet} onissued={() => void load()} />
    {:else if sheet === "enroll"}
      <EnrollCertSheet {client} onclose={closeSheet} onenrolled={() => void load()} />
    {:else if sheet === "export"}
      <ExportCertSheet {client} onclose={closeSheet} />
    {:else if sheet === "revoke"}
      <RevokeCertSheet onclose={closeSheet} onrevoke={askRevoke} />
    {:else if !ACTION_SHEETS.has(sheet)}
      <CertSheet serial={sheet} cert={sheetCert} {loading} onclose={closeSheet} onrevoke={askRevoke} />
    {/if}
  {/key}
{/if}

<ConfirmDialog
  bind:open={confirmOpen}
  title="Revoke certificate"
  message={revokeMessage}
  confirmLabel="Revoke"
  danger
  busy={revoking}
  onconfirm={revoke}
  oncancel={() => (revokeTarget = null)}
  data-testid="cert-revoke-confirm"
/>
