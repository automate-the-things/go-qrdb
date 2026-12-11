<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantBarrierActions: per tenant, the actions on its own encryption barrier.
  Each opens its sheet by URL (`?sheet=<kind>-<tenant id>`), so every sheet
  has a deep link and back and forward work.
-->
<script lang="ts">
  import type { TenantInfo } from "@qrdb/sdk";
  import { Lock, ShieldCheck, Unlock, Users } from "@lucide/svelte";
  import { Button } from "../../../components/ui/index.ts";
  import type { IconComponent } from "../../../components/ui/index.ts";
  import { openSheet } from "../../../lib/router/index.ts";
  import type { BarrierSheet } from "./tenant-sheets.ts";

  let { tenants }: { tenants: readonly TenantInfo[] } = $props();

  const actions: readonly {
    kind: BarrierSheet;
    label: string;
    icon: IconComponent;
    /** The accessible name: the label, then which tenant. */
    name: (id: string) => string;
    hint: (id: string) => string;
    testid: (id: string) => string;
  }[] = [
    {
      kind: "barrier-init",
      label: "Init Barrier",
      icon: ShieldCheck,
      name: (id) => `Init Barrier for tenant ${id}`,
      hint: (id) =>
        `Initialize the encryption barrier for tenant ${id}. For Shamir strategy, each enrolled holder claims its envelope from the CLI or the desktop app.`,
      testid: (id) => `tenant-barrier-init-btn-${id}`,
    },
    {
      kind: "holders",
      label: "Holders",
      icon: Users,
      name: (id) => `Holders of tenant ${id}`,
      hint: (id) =>
        `Share holders of tenant ${id}'s Shamir barrier: list them, and open rekey and revocation rounds.`,
      testid: (id) => `tenant-holders-btn-${id}`,
    },
    {
      kind: "unseal",
      label: "Unseal",
      icon: Unlock,
      name: (id) => `Unseal tenant ${id}`,
      hint: (id) =>
        `Unseal the encryption barrier for tenant ${id}: with its passphrase, or by a quorum of its share holders.`,
      testid: (id) => `tenant-unseal-btn-${id}`,
    },
    {
      kind: "enable-encryption",
      label: "Enable Encryption",
      icon: Lock,
      name: (id) => `Enable Encryption for tenant ${id}`,
      hint: (id) =>
        `Enable at-rest encryption for tenant ${id} by migrating its dedicated barrier from a 'none' strategy to a keyed strategy.`,
      testid: (id) => `tenant-enable-encryption-btn-${id}`,
    },
  ];
</script>

<section
  aria-labelledby="tenant-barrier-actions-title"
  class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt px-4 py-4"
  data-testid="tenant-barrier-actions"
>
  <div>
    <h2 id="tenant-barrier-actions-title" class="text-base font-medium">Encryption barriers</h2>
    <p class="text-sm text-lichen">
      Initialize or unseal a tenant's own encryption barrier, manage its share holders, or enable
      encryption on it.
    </p>
  </div>

  <!-- A list, not a second table: the tenant table above stays the page's one list of tenants. -->
  <ul
    aria-label="Tenant barriers"
    class="flex flex-col divide-y divide-pewter"
    data-testid="tenant-barrier-actions-list"
  >
    {#each tenants as t (t.id)}
      <li class="flex flex-wrap items-center gap-3 py-2" data-testid="tenant-barrier-row-{t.id}">
        <span class="min-w-32 font-mono text-sm">{t.id}</span>
        <div class="ml-auto flex flex-wrap gap-2">
          {#each actions as a (a.kind)}
            <Button
              size="sm"
              icon={a.icon}
              aria-label={a.name(t.id)}
              title={a.hint(t.id)}
              onclick={() => openSheet(`${a.kind}-${t.id}`)}
              data-testid={a.testid(t.id)}>{a.label}</Button
            >
          {/each}
        </div>
      </li>
    {/each}
  </ul>
</section>
