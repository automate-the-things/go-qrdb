<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  A user's certificate bindings in the user sheet: bind a certificate's
  SPKI thumbprint to the account, with an optional expiry, and remove one.
-->
<script lang="ts">
  import type { Client, User } from "@qrdb/sdk";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, Field, TextInput } from "../../../components/ui/index.ts";
  import { errorText } from "../tenantDefault.ts";

  let {
    client,
    user,
    onupdated,
  }: {
    client: Client;
    user: User;
    /** The server's record after a change. */
    onupdated: (user: User) => void;
  } = $props();

  let busy = $state(false);
  let bindingThumbprint = $state("");
  let bindingExpiry = $state("");
  let bindings = $derived(user.certBindings ?? []);

  /** The current local time in datetime-local form (YYYY-MM-DDTHH:mm). */
  function localDateTimeNow(): string {
    const now = new Date();
    const pad = (n: number): string => String(n).padStart(2, "0");
    return `${now.getFullYear()}-${pad(now.getMonth() + 1)}-${pad(now.getDate())}T${pad(now.getHours())}:${pad(now.getMinutes())}`;
  }

  /** Binds a certificate thumbprint to the user. */
  async function handleAddBinding(): Promise<void> {
    const thumbprint = bindingThumbprint.trim();
    if (thumbprint === "") return;
    // The server treats notAfterUnix <= 0 as "never expires": send a value
    // only for a finite future time, and none only for an empty field.
    let notAfterUnix: number | undefined;
    if (bindingExpiry !== "") {
      const ms = new Date(bindingExpiry).getTime();
      if (!Number.isFinite(ms) || ms <= Date.now()) {
        showToast("error", "Expiry must be a future date");
        return;
      }
      notAfterUnix = Math.floor(ms / 1000);
    }
    try {
      busy = true;
      onupdated(await client.users.addCertBinding(user.id, thumbprint, notAfterUnix));
      bindingThumbprint = "";
      bindingExpiry = "";
      showToast("success", "Certificate binding added");
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to add certificate binding"));
    } finally {
      busy = false;
    }
  }

  /** Removes a certificate thumbprint binding from the user. */
  async function handleRemoveBinding(thumbprint: string): Promise<void> {
    const tp = thumbprint.trim();
    if (tp === "") return;
    try {
      busy = true;
      onupdated(await client.users.removeCertBinding(user.id, tp));
      if (bindingThumbprint.trim() === tp) bindingThumbprint = "";
      showToast("success", "Certificate binding removed");
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to remove certificate binding"));
    } finally {
      busy = false;
    }
  }
</script>

<section
  class="flex flex-col gap-3"
  aria-labelledby="user-bindings-heading"
  data-testid="user-cert-bindings"
>
  <h3 id="user-bindings-heading" class="text-sm font-semibold text-bone">Certificate bindings</h3>
  <p class="text-xs text-lichen">
    Bind a certificate's base64url SHA-256 SPKI thumbprint to this user.
  </p>
  <Field label="Thumbprint">
    {#snippet control(c)}
      <TextInput
        {...c}
        mono
        bind:value={bindingThumbprint}
        placeholder="Certificate thumbprint"
        data-testid="user-binding-thumbprint"
      />
    {/snippet}
  </Field>
  <Field label="Expires" hint="Optional; without it the binding never expires.">
    {#snippet control(c)}
      <TextInput
        {...c}
        type="datetime-local"
        min={localDateTimeNow()}
        bind:value={bindingExpiry}
        data-testid="user-binding-expiry"
      />
    {/snippet}
  </Field>
  <div class="flex flex-wrap gap-2">
    <Button
      size="sm"
      variant="primary"
      disabled={busy || bindingThumbprint.trim() === ""}
      onclick={() => void handleAddBinding()}
      data-testid="user-binding-add">Add binding</Button
    >
    <Button
      size="sm"
      disabled={busy || bindingThumbprint.trim() === ""}
      onclick={() => void handleRemoveBinding(bindingThumbprint)}
      data-testid="user-binding-remove">Remove binding</Button
    >
  </div>
  {#if bindings.length === 0}
    <p class="text-sm text-lichen" data-testid="user-cert-bindings-empty">
      No certificate bindings.
    </p>
  {:else}
    <ul class="flex flex-col gap-1">
      {#each bindings as binding (binding.thumbprint)}
        <li class="flex items-center gap-2 text-xs" data-testid="user-binding-row">
          <span class="break-all font-mono" data-testid="user-binding-thumbprint-value"
            >{binding.thumbprint}</span
          >
          <span class="rounded-xs border border-pewter px-1 text-lichen">{binding.kind}</span>
          <span class="text-lichen"
            >{binding.notAfter !== undefined ? `expires ${binding.notAfter}` : "no expiry"}</span
          >
          <Button
            size="sm"
            variant="ghost"
            class="ml-auto"
            aria-label="Remove binding {binding.thumbprint}"
            disabled={busy}
            onclick={() => void handleRemoveBinding(binding.thumbprint)}>Remove</Button
          >
        </li>
      {/each}
    </ul>
  {/if}
</section>
