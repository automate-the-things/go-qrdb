<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  The ui gallery: every component in one page, each in a section the dom
  spec scopes to by its data-testid. Dev only; never in the build.
-->
<script lang="ts">
  import { Database, Plus, Trash2, Copy, KeyRound } from "@lucide/svelte";
  import { showToast } from "../stores/toast.svelte.ts";
  import {
    Button,
    ConfirmDialog,
    EmptyState,
    Field,
    IconButton,
    Menu,
    SegmentedControl,
    Select,
    Sheet,
    Signet,
    Skeleton,
    StatusDot,
    Table,
    Tabs,
    TextInput,
    Toast,
    Toggle,
    type Column,
    type MenuItem,
  } from "../components/ui/index.ts";

  let log = $state("");
  let theme = $state("dark");
  let name = $state("");
  let nameError = $derived(name === "bad" ? "Name must not be bad" : "");
  let region = $state("");
  let audited = $state(false);
  let mode = $state("raft");
  let tab = $state("keys");
  let sheetOpen = $state(false);
  let confirmOpen = $state(false);
  let typedOpen = $state(false);

  $effect(() => {
    document.documentElement.dataset["theme"] = theme;
  });

  const menuItems: MenuItem[] = [
    { id: "copy", label: "Copy id", icon: Copy, onselect: () => (log = "copy") },
    {
      id: "rotate",
      label: "Rotate key",
      icon: KeyRound,
      disabled: true,
      onselect: () => (log = "rotate"),
    },
    { id: "delete", label: "Delete", icon: Trash2, danger: true, onselect: () => (log = "delete") },
  ];

  interface Row {
    readonly name: string;
    readonly keys: number;
    readonly rev: string;
  }
  const columns: Column<Row>[] = [
    { id: "name", label: "Name", sortable: true },
    { id: "keys", label: "Keys", sortable: true, numeric: true },
    { id: "rev", label: "Revision", mono: true },
  ];
  const rows: Row[] = [
    { name: "orders", keys: 120, rev: "a1f3" },
    { name: "accounts", keys: 9, rev: "77c0" },
    { name: "events", keys: 4500, rev: "03be" },
    { name: "billing", keys: 31, rev: "ff12" },
  ];
</script>

<main class="mx-auto flex max-w-4xl flex-col gap-8 p-8">
  <header class="flex items-center justify-between">
    <h1 class="text-2xl font-semibold">ui gallery</h1>
    <SegmentedControl
      label="Theme"
      bind:value={theme}
      options={[
        { value: "dark", label: "Dark" },
        { value: "light", label: "Light" },
      ]}
      data-testid="theme-switch"
    />
  </header>
  <p data-testid="log">{log}</p>

  <section data-testid="g-button" class="flex flex-wrap items-center gap-2">
    <Button variant="primary" icon={Plus} onclick={() => (log = "primary")}>Create</Button>
    <Button onclick={() => (log = "secondary")}>Cancel</Button>
    <Button variant="ghost">Ghost</Button>
    <Button variant="danger">Delete</Button>
    <Button busy onclick={() => (log = "busy-clicked")}>Saving</Button>
    <Button disabled>Disabled</Button>
  </section>

  <section data-testid="g-iconbutton" class="flex items-center gap-2">
    <IconButton icon={Copy} label="Copy" onclick={() => (log = "icon")} />
    <IconButton icon={Database} label="Pinned" pressed={true} />
  </section>

  <section data-testid="g-field" class="flex max-w-sm flex-col gap-4">
    <Field label="Name" hint="Lowercase letters" error={nameError} required>
      {#snippet control(c)}
        <TextInput {...c} bind:value={name} data-testid="name-input" />
      {/snippet}
    </Field>
    <Field label="Region">
      {#snippet control(c)}
        <Select
          {...c}
          bind:value={region}
          placeholder="Choose a region"
          options={[
            { value: "eu", label: "Europe" },
            { value: "us", label: "United States" },
          ]}
          data-testid="region-select"
        />
      {/snippet}
    </Field>
  </section>

  <section data-testid="g-toggle">
    <Toggle label="Audited" hint="Record every read" bind:checked={audited} data-testid="audited" />
  </section>

  <section data-testid="g-segmented">
    <SegmentedControl
      label="Mode"
      bind:value={mode}
      options={[
        { value: "standalone", label: "Standalone" },
        { value: "raft", label: "Raft" },
        { value: "etcd", label: "etcd", disabled: true },
        { value: "embedded", label: "Embedded" },
      ]}
      data-testid="mode"
    />
  </section>

  <section data-testid="g-tabs">
    <Tabs
      label="Database tools"
      bind:value={tab}
      tabs={[
        { value: "keys", label: "Keys", badge: 3 },
        { value: "query", label: "Query" },
        { value: "stats", label: "Stats" },
      ]}
    >
      {#snippet panel(id)}<p>Panel {id}</p>{/snippet}
    </Tabs>
  </section>

  <section data-testid="g-statusdot" class="flex gap-4">
    <StatusDot tone="ok" label="Healthy" />
    <StatusDot tone="danger" label="Down" hideLabel />
    <StatusDot tone="warn" label="Syncing" pulse />
  </section>

  <section data-testid="g-skeleton" class="max-w-sm">
    <Skeleton lines={2} />
  </section>

  <section data-testid="g-signet" class="flex items-center gap-4">
    <Signet mark={{ state: "unsealed" }} data-testid="signet-unsealed" />
    <Signet mark={{ state: "sealed" }} scope="tenant acme" data-testid="signet-sealed" />
    <Signet mark={{ state: "ceremony", received: 2, threshold: 3 }} data-testid="signet-ceremony" />
    <Signet
      mark={{ state: "unknown" }}
      onclick={() => (log = "signet")}
      data-testid="signet-unknown"
    />
  </section>

  <section data-testid="g-emptystate">
    <EmptyState
      icon={Database}
      title="No databases"
      description="A database holds keys, documents and vectors."
      actionLabel="Create database"
      actionIcon={Plus}
      onaction={() => (log = "empty-action")}
    />
  </section>

  <section data-testid="g-menu">
    <Menu items={menuItems} data-testid="menu" />
  </section>

  <section data-testid="g-table">
    <Table
      caption="Databases"
      {columns}
      {rows}
      rowkey={(r) => r.name}
      filterable
      pageSize={3}
      onrowclick={(r) => (log = `row:${r.name}`)}
    />
  </section>

  <section data-testid="g-sheet">
    <Button onclick={() => (sheetOpen = true)} data-testid="open-sheet">Open sheet</Button>
    <Sheet bind:open={sheetOpen} title="Database orders" description="120 keys">
      <TextInput aria-label="Sheet field" data-testid="sheet-field" />
      {#snippet footer()}<Button variant="primary">Save</Button>{/snippet}
    </Sheet>
  </section>

  <section data-testid="g-confirm" class="flex gap-2">
    <Button variant="danger" onclick={() => (confirmOpen = true)} data-testid="open-confirm"
      >Delete</Button
    >
    <Button variant="danger" onclick={() => (typedOpen = true)} data-testid="open-typed"
      >Delete tenant</Button
    >
    <ConfirmDialog
      bind:open={confirmOpen}
      title="Delete database"
      message="Delete database orders and its 120 keys."
      confirmLabel="Delete"
      onconfirm={() => {
        log = "confirmed";
        confirmOpen = false;
      }}
      oncancel={() => (log = "cancelled")}
    />
    <ConfirmDialog
      bind:open={typedOpen}
      title="Delete tenant"
      message="Delete tenant acme and its 14 users."
      confirmLabel="Delete tenant"
      confirmText="acme"
      onconfirm={() => {
        log = "tenant-deleted";
        typedOpen = false;
      }}
      data-testid="typed-dialog"
    />
  </section>

  <section data-testid="g-toast">
    <Button onclick={() => showToast("success", "Unsealed")} data-testid="toast-ok">Toast</Button>
    <Button
      onclick={() => showToast("error", "Unseal failed: share 2 is not valid")}
      data-testid="toast-err">Error toast</Button
    >
  </section>
</main>
<Toast />
