<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Audit (#/ops/audit-log): the compliance-grade audit events with filters
  and cursor paging, an event's detail (?sheet=audit-<key>, keyed on the event itself), and the audit
  chain and replicated-chain verifies.
-->
<script lang="ts">
  import type { AuditEvent, AuditFilter, AuditVerifyResult, ChainContinuityResult, Client } from "@qrdb/sdk";
  import { TransportError } from "@qrdb/sdk";
  import { onMount, untrack } from "svelte";
  import { RefreshCw, ShieldCheck } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, Field, Select, Sheet, Table, TextInput } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import TenantSelect from "../../components/admin/TenantSelect.svelte";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { errorText } from "../cluster/cluster-form.ts";
  import { auditEventKey } from "./auditKey.ts";

  let { client }: { client: Client } = $props();

  /**
   * Events per server page. The server sets no default page size, so without
   * a limit every event arrives in one response and no cursor is returned.
   */
  const AUDIT_PAGE_SIZE = 100;

  let events = $state<AuditEvent[]>([]);
  let loading = $state(true);
  let total = $state(0);
  let nextCursor = $state("");
  /** Set when the audit API is not available on the active connection. */
  let unavailable = $state(false);

  let filterTenant = $state("");
  let filterActor = $state("");
  let filterResource = $state("");
  let filterAction = $state("");
  let filterOutcome = $state("");
  let filterFrom = $state("");
  let filterTo = $state("");

  let chainBusy = $state(false);
  let chainResult = $state<AuditVerifyResult | null>(null);
  let replicatedBusy = $state(false);
  let replicatedResult = $state<ChainContinuityResult | null>(null);

  /**
   * The sheet's event, however the sheet was opened: a row click, or a sheet
   * link (a reload, a deep link, a back/forward navigation) that resolved
   * against the loaded events. An audit event is immutable, so it stays the
   * sheet's event after a refetch (Apply, Clear filters, Refresh) drops it
   * from the list or moves it to another position.
   */
  let pinned = $state<AuditEvent | null>(null);

  let sheet = $derived(routerStore.sheet ?? "");
  let selected = $derived.by((): AuditEvent | null => {
    if (!sheet.startsWith("audit-")) return null;
    const key = sheet.slice("audit-".length);
    if (pinned !== null && auditEventKey(pinned) === key) return pinned;
    // A deep link (or a reload) resolves against the loaded events.
    return events.find((e) => auditEventKey(e) === key) ?? null;
  });

  // Pin an event the sheet key resolved from the loaded list, so a later
  // filter or refresh that drops it keeps the open sheet.
  $effect(() => {
    const event = selected;
    if (event !== null && event !== untrack(() => pinned)) pinned = event;
  });

  type Row = AuditEvent & { readonly index: number };
  let rows = $derived<Row[]>(events.map((e, index) => ({ ...e, index })));

  /** Opens the clicked event's sheet, keyed on the event and not its row. */
  function openEvent(r: Row): void {
    const event = events[r.index];
    if (event === undefined) return;
    pinned = event;
    openSheet(`audit-${auditEventKey(event)}`);
  }

  const columns: Column<Row>[] = [
    { id: "timestamp", label: "Time", mono: true, sortable: true },
    { id: "tenantID", label: "Tenant", sortable: true, value: (r) => r.tenantID ?? "" },
    { id: "actor", label: "Actor", sortable: true },
    { id: "action", label: "Action", sortable: true },
    { id: "resource", label: "Resource", sortable: true },
    { id: "outcome", label: "Outcome", sortable: true },
  ];

  const outcomes = [
    { value: "", label: "Any" },
    { value: "success", label: "Success" },
    { value: "failure", label: "Failure" },
    { value: "denied", label: "Denied" },
  ];

  const dateInput =
    "h-8 w-full min-w-0 rounded-sm border border-outline bg-basalt px-3 text-sm text-bone hover:border-lichen focus-visible:border-verdigris";

  function buildFilter(cursor = ""): AuditFilter {
    const f: AuditFilter = { limit: AUDIT_PAGE_SIZE };
    if (filterTenant.trim() !== "") f.tenantId = filterTenant.trim();
    if (filterActor.trim() !== "") f.actor = filterActor.trim();
    if (filterResource.trim() !== "") f.resource = filterResource.trim();
    if (filterAction.trim() !== "") f.action = filterAction.trim();
    if (filterOutcome !== "") f.outcome = filterOutcome;
    if (filterFrom !== "") f.from = new Date(filterFrom).toISOString();
    if (filterTo !== "") f.to = new Date(filterTo).toISOString();
    if (cursor !== "") f.cursor = cursor;
    return f;
  }

  /** A 404/501, or the desktop's "not implemented", means no audit API here. */
  function isUnavailable(err: unknown): boolean {
    if (err instanceof TransportError && (err.statusCode === 404 || err.statusCode === 501)) return true;
    const message = (err instanceof Error ? err.message : String(err)).toLowerCase();
    return message.includes("not implemented") || message.includes("no audit client available");
  }

  async function fetchEvents(): Promise<void> {
    loading = true;
    unavailable = false;
    try {
      const page = await client.audit.query(buildFilter());
      events = [...page.events];
      total = page.total;
      nextCursor = page.next ?? "";
    } catch (err: unknown) {
      events = [];
      total = 0;
      nextCursor = "";
      if (isUnavailable(err)) unavailable = true;
      else showToast("error", `${errorText(err)}.`);
    } finally {
      loading = false;
    }
  }

  async function loadMore(): Promise<void> {
    if (nextCursor === "") return;
    loading = true;
    try {
      const page = await client.audit.query(buildFilter(nextCursor));
      // A cursor page's total counts the events from the cursor onward
      // (-1 means the server does not know it).
      total = page.total >= 0 ? events.length + page.total : page.total;
      events = [...events, ...page.events];
      nextCursor = page.next ?? "";
    } catch (err: unknown) {
      showToast("error", `${errorText(err)}.`);
    } finally {
      loading = false;
    }
  }

  function clearFilters(): void {
    filterTenant = "";
    filterActor = "";
    filterResource = "";
    filterAction = "";
    filterOutcome = "";
    filterFrom = "";
    filterTo = "";
    void fetchEvents();
  }

  function apply(event: SubmitEvent): void {
    event.preventDefault();
    void fetchEvents();
  }

  async function verifyChain(): Promise<void> {
    chainBusy = true;
    try {
      chainResult = await client.audit.verifyChain();
    } catch (err: unknown) {
      chainResult = null;
      showToast("error", `The node did not verify the audit chain: ${errorText(err)}.`);
    } finally {
      chainBusy = false;
    }
  }

  async function verifyReplicated(): Promise<void> {
    replicatedBusy = true;
    try {
      const tenant = filterTenant.trim();
      replicatedResult = await client.audit.verifyReplicatedChain(tenant !== "" ? tenant : undefined);
    } catch (err: unknown) {
      replicatedResult = null;
      showToast("error", `The node did not verify the replicated chain: ${errorText(err)}.`);
    } finally {
      replicatedBusy = false;
    }
  }

  onMount(() => {
    void fetchEvents();
  });
</script>

<div class="flex flex-col gap-8" data-testid="audit-page">
  <header class="flex flex-wrap items-start justify-between gap-3">
    <div>
      <h1 class="text-2xl font-semibold">Audit log</h1>
      <p class="text-sm text-lichen">Query the audit events and verify their hash chains.</p>
    </div>
    <div class="flex flex-wrap gap-2">
      <Button icon={RefreshCw} busy={loading} onclick={() => void fetchEvents()} data-testid="audit-refresh">Refresh</Button>
      <Button icon={ShieldCheck} busy={chainBusy} onclick={() => void verifyChain()} data-testid="audit-verify-chain"
        >Verify audit chain</Button
      >
      <Button
        icon={ShieldCheck}
        busy={replicatedBusy}
        onclick={() => void verifyReplicated()}
        data-testid="audit-verify-replicated">Verify replicated chain</Button
      >
    </div>
  </header>

  {#if chainResult !== null}
    <p role="status" class="text-sm" data-testid="audit-chain-result">
      {#if chainResult.verified}
        The audit chain verified: {chainResult.records} record(s) in {chainResult.files} file(s){chainResult.genesis
          ? ", back to its origin"
          : ", from a pruned tail"}.
      {:else}
        The audit chain did not verify: {chainResult.reason ?? "no reason given"}.
      {/if}
    </p>
  {/if}
  {#if replicatedResult !== null}
    <p role="status" class="text-sm" data-testid="audit-replicated-result">
      {#if replicatedResult.verified}
        The replicated chain verified: {replicatedResult.records} event(s), sequence {replicatedResult.low} to {replicatedResult.head}{replicatedResult.genesis
          ? ", back to its origin"
          : ", from a pruned tail"}.
      {:else}
        The replicated chain did not verify: {replicatedResult.reason ?? "no reason given"}.
      {/if}
    </p>
  {/if}

  <form class="flex flex-wrap items-end gap-3" onsubmit={apply} novalidate data-testid="audit-filters">
    <div class="w-44">
      <Field label="Tenant" id="audit-filter-tenant">
        {#snippet control(c)}<TenantSelect id={c.id} {client} bind:value={filterTenant} allowEmpty={true} size="sm" />{/snippet}
      </Field>
    </div>
    <div class="w-40">
      <Field label="Actor">
        {#snippet control(c)}<TextInput {...c} size="sm" bind:value={filterActor} placeholder="Filter by actor" data-testid="audit-filter-actor" />{/snippet}
      </Field>
    </div>
    <div class="w-40">
      <Field label="Resource">
        {#snippet control(c)}<TextInput {...c} size="sm" bind:value={filterResource} placeholder="Filter by resource" data-testid="audit-filter-resource" />{/snippet}
      </Field>
    </div>
    <div class="w-40">
      <Field label="Action">
        {#snippet control(c)}<TextInput {...c} size="sm" bind:value={filterAction} placeholder="Filter by action" data-testid="audit-filter-action" />{/snippet}
      </Field>
    </div>
    <div class="w-36">
      <Field label="Outcome">
        {#snippet control(c)}<Select {...c} size="sm" options={outcomes} bind:value={filterOutcome} data-testid="audit-filter-outcome" />{/snippet}
      </Field>
    </div>
    <div class="w-48">
      <Field label="From">
        {#snippet control(c)}<input {...c} type="datetime-local" class={dateInput} bind:value={filterFrom} data-testid="audit-filter-from" />{/snippet}
      </Field>
    </div>
    <div class="w-48">
      <Field label="To">
        {#snippet control(c)}<input {...c} type="datetime-local" class={dateInput} bind:value={filterTo} data-testid="audit-filter-to" />{/snippet}
      </Field>
    </div>
    <div class="flex gap-2">
      <Button variant="ghost" onclick={clearFilters} data-testid="audit-clear">Clear</Button>
      <Button variant="primary" type="submit" busy={loading} data-testid="audit-apply">Apply</Button>
    </div>
  </form>

  {#if unavailable}
    <p role="status" class="text-sm" data-testid="audit-unavailable">
      The audit log API is not available on this connection. Configure an audit logger on the server, and give the user
      the <code class="font-mono">audit:query</code> permission.
    </p>
  {:else}
    <Table
      {columns}
      {rows}
      rowkey={(r) => String(r.index)}
      caption="Audit events"
      filterable
      pageSize={20}
      onrowclick={openEvent}
      data-testid="audit-table"
    >
      {#snippet empty()}No audit events match these filters.{/snippet}
    </Table>
    <div class="flex flex-wrap items-center justify-between gap-3">
      {#if total >= 0 && events.length > 0}
        <p class="text-xs text-lichen" data-testid="audit-count">
          Showing {events.length}{total > 0 ? ` of ${total}` : ""} events
        </p>
      {/if}
      {#if nextCursor !== ""}
        <Button busy={loading} onclick={() => void loadMore()} data-testid="audit-load-more">Load more</Button>
      {/if}
    </div>
  {/if}
</div>

<Sheet
  open={selected !== null}
  title="Audit event"
  description={selected === null ? "" : `${selected.action} on ${selected.resource}`}
  onclose={closeSheet}
  data-testid="audit-event-sheet"
>
  {#if selected !== null}
    <dl class="flex flex-col gap-3 text-sm" data-testid="audit-event">
      <div><dt class="text-lichen">Time</dt><dd class="font-mono">{selected.timestamp}</dd></div>
      <div><dt class="text-lichen">Actor</dt><dd>{selected.actor}</dd></div>
      {#if selected.tenantID}<div><dt class="text-lichen">Tenant</dt><dd>{selected.tenantID}</dd></div>{/if}
      {#if selected.role}<div><dt class="text-lichen">Role</dt><dd>{selected.role}</dd></div>{/if}
      <div><dt class="text-lichen">Resource</dt><dd class="break-all">{selected.resource}</dd></div>
      <div><dt class="text-lichen">Action</dt><dd>{selected.action}</dd></div>
      <div><dt class="text-lichen">Outcome</dt><dd>{selected.outcome}</dd></div>
      {#if selected.clientIP}<div><dt class="text-lichen">Client IP</dt><dd class="font-mono">{selected.clientIP}</dd></div>{/if}
      {#if selected.requestID}<div><dt class="text-lichen">Request ID</dt><dd class="break-all font-mono">{selected.requestID}</dd></div>{/if}
      {#if selected.prevHash}<div><dt class="text-lichen">Previous hash</dt><dd class="break-all font-mono">{selected.prevHash}</dd></div>{/if}
      {#if selected.attributes && Object.keys(selected.attributes).length > 0}
        <div>
          <dt class="text-lichen">Attributes</dt>
          <dd><pre class="overflow-x-auto rounded-sm bg-basalt p-3 font-mono text-xs">{JSON.stringify(selected.attributes, null, 2)}</pre></dd>
        </div>
      {/if}
    </dl>
  {/if}
</Sheet>
