<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  InviteSheet: invite a user. The server creates a pending account (or
  re-invites a pending one) and returns a one-time token, shown here once.
  Its URL is #/access/users?sheet=invite.
-->
<script lang="ts">
  import type { Client, Invitation } from "@qrdb/sdk";
  import { Copy } from "@lucide/svelte";
  import { Button, Field, Sheet, TextInput } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";

  let {
    client,
    onclose,
    oninvited,
  }: {
    client: Client;
    onclose: () => void;
    oninvited: () => void;
  } = $props();

  let open = $state(true);
  let username = $state("");
  let email = $state("");
  let name = $state("");
  let roles = $state("");
  let keyPin = $state("");
  let busy = $state(false);
  let usernameError = $state("");
  let issued: Invitation | null = $state(null);

  async function invite(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (username.trim() === "") {
      usernameError = "Enter the username to invite.";
      return;
    }
    busy = true;
    try {
      issued = await client.invitations.invite({
        username: username.trim(),
        ...(email.trim() ? { email: email.trim() } : {}),
        ...(name.trim() ? { name: name.trim() } : {}),
        ...(roles.trim()
          ? { roleIDs: roles.split(",").map((r) => r.trim()).filter(Boolean) }
          : {}),
        ...(keyPin.trim() ? { keyPinFingerprint: keyPin.trim() } : {}),
      });
      showToast("success", `Invited ${issued.username}`);
      oninvited();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The invitation was not issued. Check the fields and try again."));
    } finally {
      busy = false;
    }
  }

  async function copyToken(): Promise<void> {
    if (issued === null) return;
    try {
      await navigator.clipboard.writeText(issued.token);
      showToast("success", "Copied token");
    } catch {
      showToast("error", "The clipboard is not available. Select the token and copy it.");
    }
  }

  function close(): void {
    open = false;
    onclose();
  }
</script>

<Sheet
  bind:open
  title="Invite user"
  description="Issue a one-time token the invitee redeems to activate their account."
  onclose={close}
  data-testid="invite-sheet"
>
  {#if issued}
    <div class="flex flex-col gap-3" data-testid="invite-issued">
      <p class="text-sm text-bone">
        This token is shown once. Deliver it to {issued.username} out of band.
      </p>
      <p class="text-sm text-lichen">
        Tenant <span class="font-mono" data-testid="invite-tenant">{issued.tenantID}</span>. The invitee
        redeems it from the sign-in screen.
      </p>
      <Field label="Token">
        {#snippet control(a)}
          <TextInput {...a} mono readonly value={issued?.token ?? ""} data-testid="invite-token" />
        {/snippet}
      </Field>
      <div class="flex items-center gap-3">
        <Button icon={Copy} onclick={() => void copyToken()} data-testid="invite-copy">Copy token</Button>
        <span class="text-sm text-lichen tabular">Expires {issued.expiresAt}</span>
      </div>
    </div>
  {:else}
    <form id="invite-form" novalidate class="flex flex-col gap-3" onsubmit={(e) => void invite(e)}>
      <Field label="Username" required error={usernameError}>
        {#snippet control(a)}
          <TextInput {...a} bind:value={username} oninput={() => (usernameError = "")} data-testid="invite-username" />
        {/snippet}
      </Field>
      <Field label="Email" hint="The login key of a new account">
        {#snippet control(a)}
          <TextInput {...a} type="email" bind:value={email} data-testid="invite-email" />
        {/snippet}
      </Field>
      <Field label="Display name">
        {#snippet control(a)}
          <TextInput {...a} bind:value={name} data-testid="invite-name" />
        {/snippet}
      </Field>
      <Field label="Role IDs" hint="Comma separated, for a new account">
        {#snippet control(a)}
          <TextInput {...a} mono bind:value={roles} data-testid="invite-roles" />
        {/snippet}
      </Field>
      <Field label="Key pin" hint="Optional SPKI thumbprint; only that key can redeem the token">
        {#snippet control(a)}
          <TextInput {...a} mono bind:value={keyPin} data-testid="invite-key-pin" />
        {/snippet}
      </Field>
    </form>
  {/if}

  {#snippet footer()}
    <div class="flex w-full justify-end gap-2">
      {#if issued}
        <Button variant="primary" onclick={close} data-testid="invite-done">Done</Button>
      {:else}
        <Button variant="ghost" onclick={close}>Cancel</Button>
        <Button variant="primary" type="submit" form="invite-form" {busy} data-testid="invite-submit">
          Invite user
        </Button>
      {/if}
    </div>
  {/snippet}
</Sheet>
