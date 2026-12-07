<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Auth factors (#/access/factors): one user's authentication factors (mTLS,
  FIDO2, PIV, PKCS#11), active and revoked. Enrol a factor
  (?sheet=enrol-factor); a factor's detail (?sheet=factor-<id>) relabels,
  rotates and revokes it. Revoking keeps the factor listed as revoked; the
  user's last active factor is revoked only after a confirmation that says
  so. PINs, hard delete and factor login are not offered here.
-->
<script lang="ts">
  import type { Client, User, UserAuthFactor, UserAuthFactorType } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Fingerprint, RefreshCw } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, ConfirmDialog, Field, Select, Sheet, Table, TextInput } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { errorText } from "../cluster/cluster-form.ts";
  import { listAllUsers } from "../home/homeData.ts";

  let { client }: { client: Client } = $props();

  let users = $state<User[]>([]);
  let usersError = $state("");
  let userId = $state("");

  let factors = $state<UserAuthFactor[]>([]);
  let listError = $state("");
  let listBusy = $state(false);
  let busy = $state(false);
  // Identity of the latest list request; a newer one drops it.
  let listRequest = 0;

  let enrolType = $state<UserAuthFactorType>("mtls");
  let enrolLabel = $state("");
  let enrolCredential = $state("");
  let enrolError = $state("");
  // Identity of the open enrol form: opening it or switching users starts a
  // new one, and a submission from an older one is dropped.
  let enrolSession = 0;

  let relabelValue = $state("");
  let relabelError = $state("");
  let rotateType = $state<UserAuthFactorType>("mtls");
  let rotateCredential = $state("");
  let rotateError = $state("");
  let confirmRevoke = $state(false);

  let sheet = $derived(routerStore.sheet ?? "");
  let enrolOpen = $derived(sheet === "enrol-factor");
  let detailId = $derived(sheet.startsWith("factor-") ? sheet.slice("factor-".length) : null);
  // A factor is actionable only while it belongs to the selected user: a
  // switch must never let a mutation reach the previous user's factor.
  let detail = $derived(
    detailId === null ? null : (factors.find((f) => f.id === detailId && f.userId === userId) ?? null),
  );
  let activeCount = $derived(factors.filter((f) => f.revokedAt === undefined).length);
  let revokingLast = $derived(detail !== null && detail.revokedAt === undefined && activeCount === 1);
  let selectedUser = $derived(users.find((u) => u.id === userId) ?? null);
  let userName = $derived(selectedUser?.username ?? userId);

  const factorTypes: { value: UserAuthFactorType; label: string }[] = [
    { value: "mtls", label: "mTLS certificate" },
    { value: "fido2", label: "FIDO2 security key" },
    { value: "piv", label: "PIV smart card" },
    { value: "pkcs11", label: "PKCS#11 token" },
  ];

  const columns: Column<UserAuthFactor>[] = [
    { id: "label", label: "Label", sortable: true },
    { id: "type", label: "Type", sortable: true },
    { id: "status", label: "Status", sortable: true, value: (r) => (r.revokedAt === undefined ? "Active" : "Revoked") },
    { id: "registeredAt", label: "Enrolled", sortable: true },
    { id: "lastUsedAt", label: "Last used", sortable: true, value: (r) => r.lastUsedAt ?? "Never" },
    { id: "createdBy", label: "Enrolled by", value: (r) => r.createdBy ?? "" },
    { id: "id", label: "Factor", mono: true },
  ];

  function typeLabel(type: string): string {
    return factorTypes.find((t) => t.value === type)?.label ?? type;
  }

  function factorName(f: UserAuthFactor): string {
    return f.label !== "" ? `"${f.label}"` : `${typeLabel(f.type)} ${f.id}`;
  }

  function bytesToBase64(bytes: Uint8Array): string {
    let s = "";
    for (const b of bytes) s += String.fromCharCode(b);
    return btoa(s);
  }

  /**
   * The credential the server indexes. An mTLS factor's credential is the
   * SHA-256 of the certificate's DER, so a pasted PEM certificate is hashed
   * here; anything else must already be base64. Null when the text is
   * neither.
   */
  async function credentialFrom(type: UserAuthFactorType, text: string): Promise<string | null> {
    const trimmed = text.trim();
    const pem = /-----BEGIN CERTIFICATE-----([\s\S]*?)-----END CERTIFICATE-----/.exec(trimmed);
    if (pem !== null) {
      if (type !== "mtls") return null;
      let der: Uint8Array<ArrayBuffer>;
      try {
        der = Uint8Array.from(atob((pem[1] ?? "").replace(/\s+/g, "")), (c) => c.charCodeAt(0));
      } catch {
        return null;
      }
      const digest = await crypto.subtle.digest("SHA-256", der);
      return bytesToBase64(new Uint8Array(digest));
    }
    const compact = trimmed.replace(/\s+/g, "");
    if (compact === "" || !/^[A-Za-z0-9+/]+={0,2}$/.test(compact) || compact.length % 4 !== 0) return null;
    return compact;
  }

  function credentialHint(type: UserAuthFactorType): string {
    return type === "mtls"
      ? "Paste the client certificate (PEM); the page stores the SHA-256 of its DER. Or paste that digest in base64."
      : "The factor's lookup key in base64, as the enrolment tool printed it.";
  }

  async function loadUsers(): Promise<void> {
    try {
      // Every page: an account past the first must still be selectable.
      users = await listAllUsers(client);
      usersError = "";
      const first = users[0];
      if (userId === "" && first !== undefined) userId = first.id;
    } catch (err: unknown) {
      usersError = `The node did not return its users: ${errorText(err)}. Enter the account ID instead, or check the connection and your access, then refresh.`;
    }
  }

  // Factor permissions do not include the user directory (users:list): a
  // caller without it names the account by ID, and the factor routes alone
  // decide what it may see and change.
  let directoryUnavailable = $derived(usersError !== "" && users.length === 0);
  let accountIdText = $state("");
  let accountIdError = $state("");

  function openAccount(event: SubmitEvent): void {
    event.preventDefault();
    const id = accountIdText.trim();
    if (!/^[1-9][0-9]*$/.test(id)) {
      accountIdError = "Enter the account ID, a whole number such as 42.";
      return;
    }
    accountIdError = "";
    selectUser(id);
  }

  async function loadFactors(): Promise<void> {
    const uid = userId;
    if (uid === "") {
      factors = [];
      return;
    }
    const request = ++listRequest;
    listBusy = true;
    try {
      const list = await client.authFactors.list(uid);
      if (request !== listRequest || uid !== userId) return;
      factors = list.factors.filter((f) => f.userId === uid);
      listError = "";
    } catch (err: unknown) {
      if (request !== listRequest) return;
      factors = [];
      listError = `The node did not return ${userName}'s factors: ${errorText(err)}. Check the connection and your access, then refresh.`;
      showToast("error", `${errorText(err)}.`);
    } finally {
      if (request === listRequest) listBusy = false;
    }
  }

  async function refresh(): Promise<void> {
    await loadUsers();
    await loadFactors();
  }

  function selectUser(id: string): void {
    if (id === userId) return;
    userId = id;
    enrolSession += 1;
    // The previous user's records leave the table at once, before the new
    // list arrives, so no row of theirs can be opened under this user.
    factors = [];
    listError = "";
    confirmRevoke = false;
    closeSheet();
    void loadFactors();
  }

  function openEnrol(): void {
    enrolSession += 1;
    enrolType = "mtls";
    enrolLabel = "";
    enrolCredential = "";
    enrolError = "";
    openSheet("enrol-factor");
  }

  function openDetail(f: UserAuthFactor): void {
    relabelValue = f.label;
    relabelError = "";
    rotateType = f.type;
    rotateCredential = "";
    rotateError = "";
    openSheet(`factor-${f.id}`);
  }

  async function enrol(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    // Everything the request sends is pinned here, before the PEM is hashed:
    // the user selector stays usable while the digest runs, and a switch
    // must never enrol this certificate for the account switched to.
    const session = enrolSession;
    const uid = userId;
    const name = userName;
    const type = enrolType;
    const label = enrolLabel.trim();
    const text = enrolCredential;
    if (uid === "") {
      enrolError = "Choose the user to enrol the factor for.";
      return;
    }
    const credential = await credentialFrom(type, text);
    // The account or the sheet changed while the certificate was hashed:
    // this submission no longer describes what is on screen, so drop it.
    if (session !== enrolSession || uid !== userId || !enrolOpen) return;
    if (credential === null) {
      enrolError =
        type === "mtls" ? "Paste a PEM certificate, or the base64 SHA-256 of its DER." : "Enter the credential in base64.";
      return;
    }
    enrolError = "";
    busy = true;
    try {
      const result = await client.authFactors.add({
        userId: uid,
        type,
        credential,
        createdBy: "admin",
        ...(label !== "" ? { label } : {}),
      });
      showToast("success", `Factor ${factorName(result.factor)} enrolled for ${name}`);
      if (session === enrolSession && uid === userId) closeSheet();
      await loadFactors();
    } catch (err: unknown) {
      if (session === enrolSession) {
        enrolError = `The factor was not enrolled: ${errorText(err)}. A credential already bound to another factor is refused; enrol a different one.`;
      }
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  async function relabel(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const f = detail;
    if (f === null) return;
    const label = relabelValue.trim();
    if (label === "") {
      relabelError = "Enter a label that tells this factor apart, such as the device it lives on.";
      return;
    }
    relabelError = "";
    busy = true;
    try {
      const updated = await client.authFactors.relabel(f.id, label);
      showToast("success", `Factor ${factorName(updated)} relabelled`);
      await loadFactors();
    } catch (err: unknown) {
      relabelError = `The factor was not relabelled: ${errorText(err)}.`;
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  async function rotate(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const f = detail;
    if (f === null) return;
    // Pinned before the PEM is hashed, as in enrol: a switch of user or
    // factor while the digest runs drops this rotation.
    const type = rotateType;
    const credential = await credentialFrom(type, rotateCredential);
    if (detail?.id !== f.id) return;
    if (credential === null) {
      rotateError =
        type === "mtls"
          ? "Paste the replacement PEM certificate, or the base64 SHA-256 of its DER."
          : "Enter the replacement credential in base64.";
      return;
    }
    rotateError = "";
    busy = true;
    try {
      const replacement = await client.authFactors.rotate({
        oldFactorId: f.id,
        newFactor: { type, credential, createdBy: "admin", ...(f.label !== "" ? { label: f.label } : {}) },
      });
      showToast("success", `Factor ${factorName(f)} rotated; ${replacement.id} replaces it`);
      closeSheet();
      await loadFactors();
    } catch (err: unknown) {
      rotateError = `The factor was not rotated: ${errorText(err)}. The old factor is still active.`;
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  async function revoke(): Promise<void> {
    const f = detail;
    if (f === null) return;
    const force = revokingLast;
    busy = true;
    try {
      await client.authFactors.remove(f.id, force ? { force: true } : undefined);
      showToast("success", `Factor ${factorName(f)} revoked`);
      confirmRevoke = false;
      closeSheet();
      await loadFactors();
    } catch (err: unknown) {
      confirmRevoke = false;
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    void refresh();
  });
</script>

<div class="flex flex-col gap-8" data-testid="auth-factors-page">
  <header class="flex flex-wrap items-start justify-between gap-3">
    <div>
      <h1 class="text-2xl font-semibold">Auth Factors</h1>
      <p class="text-sm text-lichen">
        Enrol, relabel, rotate and revoke a user's certificates, security keys and smart cards.
      </p>
    </div>
    <div class="flex flex-wrap gap-2">
      <Button icon={RefreshCw} busy={listBusy} onclick={() => void refresh()} data-testid="auth-factors-refresh"
        >Refresh</Button
      >
      <Button
        variant="primary"
        icon={Fingerprint}
        disabled={userId === ""}
        onclick={openEnrol}
        data-testid="auth-factors-enrol">Enrol factor</Button
      >
    </div>
  </header>

  {#if directoryUnavailable}
    <form class="flex flex-wrap items-end gap-2" onsubmit={openAccount} novalidate data-testid="auth-factors-account-form">
      <Field
        label="Account ID"
        hint="The user directory is not available to you; name the account whose factors to list."
        required
        error={accountIdError !== "" ? accountIdError : usersError}
      >
        {#snippet control(c)}<TextInput {...c} mono bind:value={accountIdText} data-testid="auth-factors-user-id" />{/snippet}
      </Field>
      <Button type="submit" data-testid="auth-factors-user-id-open">Show factors</Button>
    </form>
  {:else}
    <Field label="User" hint="The account whose factors are listed." error={usersError}>
    {#snippet control(c)}
      <Select
        {...c}
        options={users.map((u) => ({ value: u.id, label: `${u.username} (${u.tenantId})` }))}
        value={userId}
        placeholder="Choose a user"
        onchange={(e) => selectUser((e.currentTarget as HTMLSelectElement).value)}
        data-testid="auth-factors-user"
      />
    {/snippet}
    </Field>
  {/if}

  {#if listError !== ""}
    <p role="alert" class="text-sm" data-testid="auth-factors-error">{listError}</p>
  {/if}
  <Table
    {columns}
    rows={factors}
    rowkey={(r) => r.id}
    caption={`${userName}'s auth factors`}
    filterable
    onrowclick={openDetail}
    data-testid="auth-factors-table"
  >
    {#snippet empty()}
      <div class="flex flex-col items-start gap-2">
        <span>{userId === "" ? "Choose a user to see their factors." : `${userName} has no auth factors yet.`}</span>
        {#if userId !== ""}
          <Button icon={Fingerprint} onclick={openEnrol} data-testid="auth-factors-empty-enrol">Enrol factor</Button>
        {/if}
      </div>
    {/snippet}
  </Table>
</div>

<Sheet
  open={enrolOpen}
  title={`Enrol factor for ${userName}`}
  description="Binds a credential to the account; the user can then sign in with it."
  onclose={closeSheet}
  data-testid="auth-factor-enrol-sheet"
>
  <form id="auth-factor-enrol-form" class="flex flex-col gap-4" onsubmit={(e) => void enrol(e)} novalidate>
    <Field label="Type">
      {#snippet control(c)}<Select {...c} options={factorTypes} bind:value={enrolType} data-testid="auth-factor-type" />{/snippet}
    </Field>
    <Field label="Label" hint="A name that tells this factor apart, such as the device it lives on.">
      {#snippet control(c)}<TextInput {...c} bind:value={enrolLabel} placeholder="Work laptop" data-testid="auth-factor-label" />{/snippet}
    </Field>
    <Field label="Credential" hint={credentialHint(enrolType)} required error={enrolError}>
      {#snippet control(c)}<TextInput {...c} mono bind:value={enrolCredential} data-testid="auth-factor-credential" />{/snippet}
    </Field>
  </form>
  {#snippet footer()}
    <Button variant="primary" type="submit" form="auth-factor-enrol-form" {busy} data-testid="auth-factor-enrol-submit"
      >Enrol factor</Button
    >
  {/snippet}
</Sheet>

<Sheet
  open={detailId !== null}
  title={detail === null ? "Factor" : `Factor ${factorName(detail)}`}
  description={detail?.revokedAt === undefined ? "Active: the user can sign in with it." : "Revoked: it no longer signs anyone in."}
  onclose={closeSheet}
  data-testid="auth-factor-detail-sheet"
>
  {#if detail === null}
    <p class="text-sm text-lichen" data-testid="auth-factor-detail-missing">
      This factor is not among {userName}'s factors. Refresh the list, then open it again.
    </p>
  {:else}
    <dl class="flex flex-col gap-3 text-sm" data-testid="auth-factor-detail">
      <div><dt class="text-lichen">Factor</dt><dd class="break-all font-mono">{detail.id}</dd></div>
      <div><dt class="text-lichen">Type</dt><dd>{typeLabel(detail.type)}</dd></div>
      <div><dt class="text-lichen">Status</dt><dd>{detail.revokedAt === undefined ? "Active" : `Revoked ${detail.revokedAt}`}</dd></div>
      <div><dt class="text-lichen">Enrolled</dt><dd>{detail.registeredAt}</dd></div>
      <div><dt class="text-lichen">Last used</dt><dd>{detail.lastUsedAt ?? "Never"}</dd></div>
      <div><dt class="text-lichen">Enrolled by</dt><dd>{detail.createdBy ?? ""}</dd></div>
      <div><dt class="text-lichen">Credential</dt><dd class="break-all font-mono">{detail.credential}</dd></div>
      {#if detail.spkiCredential !== undefined}
        <div><dt class="text-lichen">Public key digest</dt><dd class="break-all font-mono">{detail.spkiCredential}</dd></div>
      {/if}
      <div>
        <dt class="text-lichen">Metadata</dt>
        <dd class="break-all font-mono">
          {#each Object.entries(detail.metadata) as [k, v] (k)}<div>{k}={v}</div>{/each}
        </dd>
      </div>
    </dl>

    {#if detail.revokedAt === undefined}
      <form id="auth-factor-relabel-form" class="mt-6 flex flex-col gap-4" onsubmit={(e) => void relabel(e)} novalidate>
        <Field label="Label" required error={relabelError}>
          {#snippet control(c)}<TextInput {...c} bind:value={relabelValue} data-testid="auth-factor-relabel-value" />{/snippet}
        </Field>
        <div>
          <Button type="submit" {busy} data-testid="auth-factor-relabel">Relabel factor</Button>
        </div>
      </form>

      <form id="auth-factor-rotate-form" class="mt-6 flex flex-col gap-4" onsubmit={(e) => void rotate(e)} novalidate>
        <Field label="Replacement type">
          {#snippet control(c)}<Select {...c} options={factorTypes} bind:value={rotateType} data-testid="auth-factor-rotate-type" />{/snippet}
        </Field>
        <Field label="Replacement credential" hint={credentialHint(rotateType)} required error={rotateError}>
          {#snippet control(c)}<TextInput {...c} mono bind:value={rotateCredential} data-testid="auth-factor-rotate-credential" />{/snippet}
        </Field>
        <div>
          <Button type="submit" {busy} data-testid="auth-factor-rotate">Rotate factor</Button>
        </div>
      </form>
    {/if}
  {/if}
  {#snippet footer()}
    {#if detail !== null && detail.revokedAt === undefined}
      <Button variant="danger" onclick={() => (confirmRevoke = true)} data-testid="auth-factor-revoke">Revoke factor</Button>
    {/if}
  {/snippet}
</Sheet>

<ConfirmDialog
  bind:open={confirmRevoke}
  title="Revoke factor"
  message={detail === null
    ? ""
    : revokingLast
      ? `Revoke factor ${factorName(detail)}. It is ${userName}'s last active factor: they cannot sign in with a factor until one is enrolled again. The factor stays listed as revoked.`
      : `Revoke factor ${factorName(detail)}. ${userName} can no longer sign in with it. The factor stays listed as revoked.`}
  confirmLabel="Revoke factor"
  {busy}
  onconfirm={revoke}
  data-testid="auth-factor-revoke-confirm"
/>
