<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Audit (#/ops/audit-log): the compliance-grade audit events with filters
  and cursor paging, an event's detail (?sheet=audit-<key>), and the audit
  chain and replicated-chain verifies.
-->
<script lang="ts">
  import type { AuditFilter, AuditVerifyResult, ChainContinuityResult, Client } from "@qrdb/sdk";
  import { TransportError } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { RefreshCw, ShieldCheck } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, Field, Select, Sheet, Table, TextInput } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import TenantSelect from "../../components/admin/TenantSelect.svelte";
  import { closeSheet, closeSheetReplace, openSheet, routerStore } from "../../lib/router/index.ts";
  import { errorText } from "../cluster/cluster-form.ts";
  import { AuditRowKeyer, clientIpOf, isCurrentRequest, isStaleSheet, requestIdOf, selectedRow, tenantIdOf } from "./audit-rows.ts";
  import type { AuditRow as Row, WireAuditEvent } from "./audit-rows.ts";

  let { client }: { client: Client } = $props();

  /**
   * Events per server page. The server sets no default page size, so without
   * a limit every event arrives in one response and no cursor is returned.
   */
  const AUDIT_PAGE_SIZE = 100;

  let events = $state<WireAuditEvent[]>([]);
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

  let sheet = $derived(routerStore.sheet ?? "");

  /**
   * The keyed rows of events, computed once per event (setEvents, appendEvents): the
   * table and the sheet share them, so no event is fingerprinted twice.
   */
  let rows = $state.raw<Row[]>([]);
  /**
   * The rows of the last load that succeeded, null before one has. Only a
   * successful load decides whether an open sheet's event is gone: a failed
   * refresh keeps the sheet and the event it shows.
   */
  let okRows = $state.raw<Row[] | null>(null);
  let selected = $derived(selectedRow(sheet, okRows ?? rows));

  // An open event that a filter or refetch dropped from the list closes, so
  // the URL drops its sheet instead of naming an event the page cannot show.
  // The close replaces the sheet's history entry rather than pushing a new
  // one: Back then leaves the list instead of reopening a sheet that closes
  // again at once.
  $effect(() => {
    if (isStaleSheet(sheet, okRows, loading)) closeSheetReplace();
  });

  const columns: Column<Row>[] = [
    { id: "timestamp", label: "Time", mono: true, sortable: true },
    { id: "tenantId", label: "Tenant", sortable: true, value: (r) => tenantIdOf(r) },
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

  /**
   * The generation of the latest query. Each query takes the next one, and
   * only the latest may apply its response (isCurrentRequest): an older
   * query that answers late changes nothing.
   */
  let requestGen = 0;

  /** Keys the rows: a cursor page's events only, never the ones already loaded. */
  const keyer = new AuditRowKeyer();

  /** Replaces the loaded events and their keyed rows in one step (a query's response). */
  function setEvents(next: WireAuditEvent[]): void {
    events = next;
    rows = keyer.reset(next);
  }

  /** Appends a cursor page's events and their keyed rows, keying only the page. */
  function appendEvents(page: readonly WireAuditEvent[]): void {
    events = [...events, ...page];
    rows = keyer.append(page);
  }

  async function fetchEvents(): Promise<void> {
    const gen = ++requestGen;
    loading = true;
    unavailable = false;
    try {
      const page = await client.audit.query(buildFilter());
      if (!isCurrentRequest(gen, requestGen)) return;
      setEvents([...page.events]);
      total = page.total;
      nextCursor = page.next ?? "";
      okRows = rows;
    } catch (err: unknown) {
      if (!isCurrentRequest(gen, requestGen)) return;
      setEvents([]);
      total = 0;
      nextCursor = "";
      if (isUnavailable(err)) unavailable = true;
      else showToast("error", `${errorText(err)}.`);
    } finally {
      if (isCurrentRequest(gen, requestGen)) loading = false;
    }
  }

  async function loadMore(): Promise<void> {
    // A page of the cursor belongs to the list it came with: none while a
    // query for a new list is in flight.
    if (nextCursor === "" || loading) return;
    const gen = ++requestGen;
    loading = true;
    try {
      const page = await client.audit.query(buildFilter(nextCursor));
      if (!isCurrentRequest(gen, requestGen)) return;
      // A cursor page's total counts the events from the cursor onward
      // (-1 means the server does not know it).
      total = page.total >= 0 ? events.length + page.total : page.total;
      appendEvents(page.events);
      nextCursor = page.next ?? "";
      okRows = rows;
    } catch (err: unknown) {
      if (!isCurrentRequest(gen, requestGen)) return;
      showToast("error", `${errorText(err)}.`);
    } finally {
      if (isCurrentRequest(gen, requestGen)) loading = false;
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
      rowkey={(r) => r.key}
      caption="Audit events"
      filterable
      pageSize={20}
      onrowclick={(r) => openSheet(`audit-${r.key}`)}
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
      {#if tenantIdOf(selected)}<div><dt class="text-lichen">Tenant</dt><dd>{tenantIdOf(selected)}</dd></div>{/if}
      {#if selected.role}<div><dt class="text-lichen">Role</dt><dd>{selected.role}</dd></div>{/if}
      <div><dt class="text-lichen">Resource</dt><dd class="break-all">{selected.resource}</dd></div>
      <div><dt class="text-lichen">Action</dt><dd>{selected.action}</dd></div>
      <div><dt class="text-lichen">Outcome</dt><dd>{selected.outcome}</dd></div>
      {#if clientIpOf(selected)}<div><dt class="text-lichen">Client IP</dt><dd class="font-mono">{clientIpOf(selected)}</dd></div>{/if}
      {#if requestIdOf(selected)}<div><dt class="text-lichen">Request ID</dt><dd class="break-all font-mono">{requestIdOf(selected)}</dd></div>{/if}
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
