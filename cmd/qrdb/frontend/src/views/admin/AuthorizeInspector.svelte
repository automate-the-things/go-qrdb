<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.

  Access > Authorize: ask the server whether an identity may perform an
  action on a resource. Every decision is the server's; this page never
  evaluates a permission itself.
-->
<script lang="ts">
  import type { AuthorizeDecision, AuthorizeRequest, Client } from "@qrdb/sdk";
  import { ShieldQuestion } from "@lucide/svelte";
  import { Button, Field, TextInput } from "../../components/ui/index.ts";
  import PageHeader from "../../components/PageHeader.svelte";
  import StatusBadge from "../../components/StatusBadge.svelte";
  import HelpTip from "../../components/HelpTip.svelte";

  let { client }: { client: Client } = $props();

  let subject = $state("");
  let tenantId = $state("");
  let roles = $state("");
  let resource = $state("");
  let action = $state("");

  let identityError = $state("");
  let resourceError = $state("");
  let actionError = $state("");
  let asking = $state(false);

  /** The question last sent, echoed beside its answer. */
  let asked = $state<AuthorizeRequest | null>(null);
  /** The server's decision for the question last sent. */
  let decision = $state<AuthorizeDecision | null>(null);
  /** The server's message when it refused the question last sent. */
  let refusal = $state("");

  /** Splits the comma-separated roles field into role names. */
  function parseRoles(value: string): string[] {
    return value
      .split(",")
      .map((r) => r.trim())
      .filter((r) => r !== "");
  }

  /** Builds the question from the form, or null when the form is invalid. */
  function buildRequest(): AuthorizeRequest | null {
    const s = subject.trim();
    const t = tenantId.trim();
    const r = resource.trim();
    const a = action.trim();
    identityError = "";
    if (s !== "" && t === "") {
      identityError =
        "Enter the tenant of this subject, or clear the subject to ask about yourself.";
    } else if (t !== "" && s === "") {
      identityError =
        "Enter the subject in this tenant, or clear the tenant to ask about yourself.";
    }
    resourceError = r === "" ? "Enter a resource, for example kv." : "";
    actionError = a === "" ? "Enter an action, for example get." : "";
    if (identityError || resourceError || actionError) {
      return null;
    }
    if (s === "" && t === "") {
      return { resource: r, action: a };
    }
    const roleNames = parseRoles(roles);
    return {
      identity:
        roleNames.length > 0
          ? { subject: s, tenant_id: t, roles: roleNames }
          : { subject: s, tenant_id: t },
      resource: r,
      action: a,
    };
  }

  /** Sends the question to the server and shows its answer. */
  async function ask(): Promise<void> {
    const req = buildRequest();
    if (req === null) {
      return;
    }
    asking = true;
    asked = req;
    decision = null;
    refusal = "";
    try {
      decision = await client.roles.authorize(req);
    } catch (err: unknown) {
      refusal = err instanceof Error ? err.message : String(err);
    } finally {
      asking = false;
    }
  }

  const askedIdentity = $derived(
    asked?.identity
      ? `${asked.identity.subject} in tenant ${asked.identity.tenant_id}`
      : "You (the signed-in identity)",
  );
  const askedRoles = $derived(
    asked?.identity?.roles && asked.identity.roles.length > 0
      ? asked.identity.roles.join(", ")
      : "Resolved by the server",
  );
</script>

<PageHeader
  title="Authorize"
  description="Ask the server whether an identity may perform an action on a resource."
/>

<div class="flex flex-col gap-6">
  <form
    class="flex flex-col gap-4 rounded-lg border border-pewter bg-felt p-4"
    aria-label="Ask an authorization question"
    data-testid="authorize-form"
    onsubmit={(e) => {
      e.preventDefault();
      void ask();
    }}
  >
    <div class="flex items-center gap-2 text-sm text-lichen">
      <span>Leave subject and tenant empty to ask about yourself.</span>
      <HelpTip
        text="Asking about another identity needs the permissions:resolve permission in that identity's tenant. The server answers; this page never decides."
      />
    </div>
    <div class="grid grid-cols-1 gap-3 md:grid-cols-3">
      <Field label="Subject" error={identityError} hint="User id or name">
        {#snippet control(a)}
          <TextInput
            {...a}
            mono
            autocomplete="off"
            placeholder="alice"
            bind:value={subject}
            data-testid="authorize-subject"
          />
        {/snippet}
      </Field>
      <Field label="Tenant">
        {#snippet control(a)}
          <TextInput
            {...a}
            mono
            autocomplete="off"
            placeholder="acme"
            bind:value={tenantId}
            data-testid="authorize-tenant"
          />
        {/snippet}
      </Field>
      <Field label="Roles" hint="Comma separated; empty uses the roles the server resolves">
        {#snippet control(a)}
          <TextInput
            {...a}
            mono
            autocomplete="off"
            placeholder="reader, writer"
            bind:value={roles}
            data-testid="authorize-roles"
          />
        {/snippet}
      </Field>
    </div>
    <div class="grid grid-cols-1 gap-3 md:grid-cols-3">
      <Field label="Resource" required error={resourceError}>
        {#snippet control(a)}
          <TextInput
            {...a}
            mono
            autocomplete="off"
            placeholder="kv"
            bind:value={resource}
            data-testid="authorize-resource"
          />
        {/snippet}
      </Field>
      <Field label="Action" required error={actionError}>
        {#snippet control(a)}
          <TextInput
            {...a}
            mono
            autocomplete="off"
            placeholder="get"
            bind:value={action}
            data-testid="authorize-action"
          />
        {/snippet}
      </Field>
      <div class="flex items-end pb-0.5">
        <Button
          variant="primary"
          type="submit"
          icon={ShieldQuestion}
          busy={asking}
          data-testid="authorize-submit">Ask the server</Button
        >
      </div>
    </div>
  </form>

  {#if asked && !asking && (decision || refusal)}
    <section
      class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4"
      aria-label="Server answer"
      aria-live="polite"
      data-testid="authorize-result"
    >
      {#if decision}
        <div class="flex items-center gap-3">
          <StatusBadge
            label={decision.allowed ? "Allowed" : "Denied"}
            variant={decision.allowed ? "success" : "error"}
          />
          <span class="text-sm text-bone" data-testid="authorize-verdict">
            {decision.allowed ? "The server allows this action." : "The server denies this action."}
          </span>
        </div>
        {#if !decision.allowed}
          <p class="font-mono text-sm text-bone" data-testid="authorize-reason">
            {decision.reason || "The server gave no reason."}
          </p>
        {/if}
      {:else}
        <div class="flex items-center gap-3">
          <StatusBadge label="Question refused" variant="warning" />
          <span class="text-sm text-bone">The server did not answer this question.</span>
        </div>
        <p class="font-mono text-sm text-bone" role="alert" data-testid="authorize-error">
          {refusal}
        </p>
        <p class="text-sm text-lichen">
          Check that you are signed in, and that you hold permissions:resolve in the tenant you
          asked about.
        </p>
      {/if}
      <dl class="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 text-sm" data-testid="authorize-asked">
        <dt class="text-lichen">Identity</dt>
        <dd class="font-mono text-bone">{askedIdentity}</dd>
        <dt class="text-lichen">Roles</dt>
        <dd class="font-mono text-bone">{askedRoles}</dd>
        <dt class="text-lichen">Resource</dt>
        <dd class="font-mono text-bone">{asked.resource}</dd>
        <dt class="text-lichen">Action</dt>
        <dd class="font-mono text-bone">{asked.action}</dd>
      </dl>
    </section>
  {/if}
</div>
