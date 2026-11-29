<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  PermissionsPage: the permissions inspector. Ask the daemon whether an
  identity (the caller, or another subject) may perform an action on a
  resource, over POST /permissions/authorize, and show the decision and its
  reason. Deep link: #/access/permissions. REST only.
-->
<script lang="ts">
  import type { AuthorizeDecision, AuthorizeRequest, Client } from "@qrdb/sdk";
  import { NotImplementedError } from "@qrdb/sdk";
  import { ShieldQuestion } from "@lucide/svelte";
  import { Button, EmptyState, Field, StatusDot, TextInput } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import PageHead from "../PageHead.svelte";
  import Panel from "../Panel.svelte";

  let { client }: { client: Client } = $props();

  let resource = $state("");
  let action = $state("");
  let subject = $state("");
  let tenantId = $state("");
  let roles = $state("");
  let resourceError = $state("");
  let actionError = $state("");
  let checking = $state(false);
  let unsupported = $state(false);
  let decision: (AuthorizeDecision & { asked: string }) | null = $state(null);

  function request(): AuthorizeRequest {
    const base = { resource: resource.trim(), action: action.trim() };
    if (subject.trim() === "") return base;
    const roleList = roles
      .split(",")
      .map((r) => r.trim())
      .filter((r) => r !== "");
    return {
      ...base,
      identity: {
        subject: subject.trim(),
        ...(tenantId.trim() !== "" ? { tenantId: tenantId.trim() } : {}),
        ...(roleList.length > 0 ? { roles: roleList } : {}),
      },
    };
  }

  async function check(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    resourceError = resource.trim() === "" ? "Enter a resource, such as kv/ops/config." : "";
    actionError = action.trim() === "" ? "Enter an action, such as kv:read." : "";
    if (resourceError !== "" || actionError !== "") return;
    checking = true;
    try {
      const req = request();
      const d = await client.roles.authorize(req);
      decision = { ...d, asked: `${req.identity?.subject ?? "You"} · ${req.action} · ${req.resource}` };
    } catch (err: unknown) {
      if (err instanceof NotImplementedError) {
        unsupported = true;
      } else {
        showToast("error", errorText(err, "The check did not run. Check the connection and try again."));
      }
    } finally {
      checking = false;
    }
  }
</script>

<PageHead title="Permissions" description="Check whether an identity may perform an action on a resource." />

{#if unsupported}
  <EmptyState
    icon={ShieldQuestion}
    title="The inspector runs over the REST API only"
    description="Connect to a daemon over the web client, or use the qrdb CLI, to check permissions."
    data-testid="permissions-unsupported"
  />
{:else}
  <div class="flex flex-col gap-4">
    <Panel title="Request">
      <form id="permissions-form" novalidate class="grid gap-3 md:grid-cols-2" onsubmit={(e) => void check(e)}>
        <Field label="Resource" required error={resourceError}>
          {#snippet control(a)}
            <TextInput {...a} bind:value={resource} oninput={() => (resourceError = "")} data-testid="permissions-resource" />
          {/snippet}
        </Field>
        <Field label="Action" required error={actionError}>
          {#snippet control(a)}
            <TextInput {...a} bind:value={action} oninput={() => (actionError = "")} data-testid="permissions-action" />
          {/snippet}
        </Field>
        <Field label="Subject" hint="Leave empty to check your own access.">
          {#snippet control(a)}
            <TextInput {...a} bind:value={subject} data-testid="permissions-subject" />
          {/snippet}
        </Field>
        <Field label="Tenant" hint="The subject's tenant. Empty means yours.">
          {#snippet control(a)}
            <TextInput {...a} bind:value={tenantId} disabled={subject.trim() === ""} data-testid="permissions-tenant" />
          {/snippet}
        </Field>
        <Field label="Roles" hint="The subject's roles, separated by commas.">
          {#snippet control(a)}
            <TextInput {...a} bind:value={roles} disabled={subject.trim() === ""} data-testid="permissions-roles" />
          {/snippet}
        </Field>
        <div class="flex items-end">
          <Button variant="primary" type="submit" busy={checking} data-testid="permissions-check">Check access</Button>
        </div>
      </form>
    </Panel>

    {#if decision !== null}
      <Panel title="Decision">
        <div class="flex flex-col gap-2 text-sm text-bone" data-testid="permissions-decision">
          <StatusDot tone={decision.allowed ? "ok" : "danger"} label={decision.allowed ? "Allowed" : "Denied"} />
          <p class="font-mono text-xs">{decision.asked}</p>
          {#if decision.reason !== ""}
            <p data-testid="permissions-reason">{decision.reason}</p>
          {/if}
        </div>
      </Panel>
    {/if}
  </div>
{/if}
