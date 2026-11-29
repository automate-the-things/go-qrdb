<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  UserBindings: the certificate bindings of one user. A binding ties a
  certificate thumbprint to the account, optionally until an expiry.
-->
<script lang="ts">
  import type { CertBinding, Client, User } from "@qrdb/sdk";
  import { Plus, Trash2 } from "@lucide/svelte";
  import { Button, Field, IconButton, Table, TextInput, type Column } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";

  let {
    client,
    user,
    onchange,
  }: {
    client: Client;
    user: User;
    onchange: (user: User) => void;
  } = $props();

  let thumbprint = $state("");
  let expiry = $state("");
  let busy = $state(false);
  let expiryError = $state("");

  const bindings: readonly CertBinding[] = $derived(user.certBindings ?? []);

  const columns: readonly Column<CertBinding>[] = [
    { id: "thumbprint", label: "Thumbprint", mono: true, sortable: true },
    { id: "kind", label: "Kind" },
    { id: "notAfter", label: "Expires", value: (b) => expires(b), sortable: true },
    { id: "actions", label: "Actions", width: "w-16" },
  ];

  /** The expiry as a UTC date and time, or "No expiry". */
  function expires(b: CertBinding): string {
    if (!b.notAfter) return "No expiry";
    const d = new Date(b.notAfter);
    return Number.isFinite(d.getTime()) ? d.toISOString().slice(0, 16).replace("T", " ") + " UTC" : String(b.notAfter);
  }

  /** Binds the thumbprint to the user; a blank expiry never expires. */
  async function add(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const tp = thumbprint.trim();
    if (tp === "") return;
    expiryError = "";
    let notAfterUnix: number | undefined;
    if (expiry !== "") {
      const ms = new Date(expiry).getTime();
      if (!Number.isFinite(ms) || ms <= Date.now()) {
        expiryError = "Expiry must be in the future. Pick a later time, or leave it blank.";
        return;
      }
      notAfterUnix = Math.floor(ms / 1000);
    }
    busy = true;
    try {
      onchange(await client.users.addCertBinding(user.id, tp, notAfterUnix));
      thumbprint = "";
      expiry = "";
      showToast("success", "Certificate bound");
    } catch (err: unknown) {
      showToast("error", errorText(err, "The binding was not added. Check the thumbprint and try again."));
    } finally {
      busy = false;
    }
  }

  /** Removes one binding from the user. */
  async function remove(tp: string): Promise<void> {
    busy = true;
    try {
      onchange(await client.users.removeCertBinding(user.id, tp));
      showToast("success", "Certificate unbound");
    } catch (err: unknown) {
      showToast("error", errorText(err, "The binding was not removed. Try again."));
    } finally {
      busy = false;
    }
  }
</script>

<Panel
  title="Certificate bindings"
  description="Certificates that sign in as this user."
  data-testid="user-cert-bindings"
>
  <Table
    {columns}
    rows={bindings}
    rowkey={(b) => b.thumbprint}
    caption="Certificate bindings"
    data-testid="user-binding"
  >
    {#snippet cell(b, col)}
      {#if col.id === "actions"}
        <IconButton
          icon={Trash2}
          label="Unbind certificate {b.thumbprint}"
          variant="danger"
          size="sm"
          disabled={busy}
          data-testid="user-binding-remove"
          onclick={() => void remove(b.thumbprint)}
        />
      {:else if col.id === "thumbprint"}
        <span data-testid="user-binding-thumbprint-value">{b.thumbprint}</span>
      {:else if col.id === "notAfter"}
        {expires(b)}
      {:else}
        {b.kind}
      {/if}
    {/snippet}
    {#snippet empty()}
      <span data-testid="user-cert-bindings-empty">No certificate is bound. Bind one below.</span>
    {/snippet}
  </Table>

  <form class="mt-4 grid gap-3 sm:grid-cols-[1fr_14rem_auto] sm:items-end" onsubmit={(e) => void add(e)}>
    <Field label="Thumbprint" hint="Base64url SHA-256 of the certificate's public key">
      {#snippet control(a)}
        <TextInput {...a} mono bind:value={thumbprint} data-testid="user-binding-thumbprint" />
      {/snippet}
    </Field>
    <Field label="Expires" hint="Blank never expires" error={expiryError}>
      {#snippet control(a)}
        <TextInput
          {...a}
          type="datetime-local"
          bind:value={expiry}
          oninput={() => (expiryError = "")}
          data-testid="user-binding-expiry"
        />
      {/snippet}
    </Field>
    <Button
      type="submit"
      icon={Plus}
      {busy}
      disabled={thumbprint.trim() === ""}
      data-testid="user-binding-add"
    >
      Bind certificate
    </Button>
  </form>
</Panel>
