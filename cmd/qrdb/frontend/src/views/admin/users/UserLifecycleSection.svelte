<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  A user's lifecycle in the user sheet: its state, and the moves the
  server allows from it (activate a pending account, suspend and unsuspend,
  enable and disable). Suspending asks first.
-->
<script lang="ts">
  import type { Client, User } from "@qrdb/sdk";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, ConfirmDialog, StatusDot } from "../../../components/ui/index.ts";
  import { errorText } from "../tenantDefault.ts";
  import { lifecycleTone } from "./lifecycle.ts";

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
  let confirmSuspendOpen = $state(false);

  /**
   * The lifecycle states the backend moves to active (EnableUser) and to
   * disabled (DisableUser), mirroring the transition graph in
   * pkg/user/lifecycle.go. Deleting is terminal and offers neither.
   */
  const ENABLEABLE = new Set(["pending", "suspended", "locked", "disabled"]);
  const DISABLEABLE = new Set(["pending", "active", "suspended", "locked"]);

  /** Enables or disables the user. */
  async function handleSetEnabled(enable: boolean): Promise<void> {
    try {
      busy = true;
      if (enable) await client.users.enable(user.id);
      else await client.users.disable(user.id);
      onupdated(await client.users.get(user.id));
      showToast("success", `User "${user.username}" ${enable ? "enabled" : "disabled"}`);
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to change user state"));
    } finally {
      busy = false;
    }
  }

  /** Activates a pending account: pending → active, the user can sign in. */
  async function handleActivate(): Promise<void> {
    try {
      busy = true;
      onupdated(await client.users.activatePending(user.id));
      showToast(
        "success",
        `User "${user.username}" activated: the account is active and can sign in`,
      );
    } catch (err: unknown) {
      showToast(
        "error",
        `Could not activate "${user.username}": ${errorText(err, "the server refused the request")}. Only a pending account can be activated; reload the user to see its current state.`,
      );
    } finally {
      busy = false;
    }
  }

  /** Suspends (active → suspended) or unsuspends (suspended → active). */
  async function handleSuspend(suspend: boolean): Promise<void> {
    const name = user.username;
    try {
      busy = true;
      if (suspend) await client.users.suspend(user.id);
      else await client.users.unsuspend(user.id);
      onupdated(await client.users.get(user.id));
      showToast(
        "success",
        suspend
          ? `User "${name}" suspended: sign-in is refused until the user is unsuspended`
          : `User "${name}" unsuspended: the account is active again`,
      );
    } catch (err: unknown) {
      const cause = errorText(err, "the server refused the request");
      showToast(
        "error",
        suspend
          ? `Could not suspend "${name}": ${cause}. Only an active account can be suspended; reload the user to see its current state.`
          : `Could not unsuspend "${name}": ${cause}. Only a suspended account can be unsuspended; reload the user to see its current state.`,
      );
    } finally {
      busy = false;
      confirmSuspendOpen = false;
    }
  }
</script>

<section
  class="flex flex-col gap-3"
  aria-labelledby="user-lifecycle-heading"
  data-testid="user-lifecycle"
>
  <h3 id="user-lifecycle-heading" class="text-sm font-semibold text-bone">Lifecycle</h3>
  <span data-testid="user-lifecycle-badge"
    ><StatusDot tone={lifecycleTone(user.lifecycle)} label={user.lifecycle} /></span
  >
  {#if !user.system}
    <div class="flex flex-wrap gap-2">
      {#if user.lifecycle === "pending"}
        <Button
          size="sm"
          variant="primary"
          disabled={busy}
          onclick={() => void handleActivate()}
          data-testid="user-activate">Activate user</Button
        >
      {/if}
      {#if user.lifecycle === "active"}
        <Button
          size="sm"
          disabled={busy}
          onclick={() => (confirmSuspendOpen = true)}
          data-testid="user-suspend">Suspend user</Button
        >
      {/if}
      {#if user.lifecycle === "suspended"}
        <Button
          size="sm"
          disabled={busy}
          onclick={() => void handleSuspend(false)}
          data-testid="user-unsuspend">Unsuspend user</Button
        >
      {/if}
      {#if ENABLEABLE.has(user.lifecycle)}
        <Button
          size="sm"
          disabled={busy}
          onclick={() => void handleSetEnabled(true)}
          data-testid="user-enable">Enable user</Button
        >
      {/if}
      {#if DISABLEABLE.has(user.lifecycle)}
        <Button
          size="sm"
          disabled={busy}
          onclick={() => void handleSetEnabled(false)}
          data-testid="user-disable">Disable user</Button
        >
      {/if}
    </div>
  {/if}
</section>

<ConfirmDialog
  bind:open={confirmSuspendOpen}
  title="Suspend user"
  message={`Suspend "${user.username}"? The account moves from active to suspended and every sign-in is refused until you unsuspend it. Its data, roles and certificate bindings are kept.`}
  confirmLabel="Suspend"
  {busy}
  onconfirm={() => handleSuspend(true)}
  data-testid="user-suspend-dialog"
/>
