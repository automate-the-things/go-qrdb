// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The Home page's data: what it loads from the node and how it turns that
 * into the "Needs your action" list. Kept apart from the page so the list
 * rules read in one place.
 */

import type {
  BackupInfo,
  CapabilitiesResponse,
  Client,
  HealthResponse,
  PendingJoinRequest,
  SealStatus,
  StatusResponse,
  User,
} from "@qrdb/sdk";
import type { AdminView } from "../../stores/navigation.svelte.ts";

/** One row of the "Needs your action" list. */
export interface ActionItem {
  readonly id: string;
  /** What needs doing, as the action: "Activate 2 pending users". */
  readonly title: string;
  /** One line on why. */
  readonly detail: string;
  /** The page that does it. */
  readonly view: AdminView;
  /** The sheet to open on that page, if any. */
  readonly sheet?: string;
  /** The list filter to select on that page (its ?filter=), if any. */
  readonly filter?: string;
}

/** Everything Home shows; each part is null when the node does not answer it. */
export interface HomeData {
  readonly health: HealthResponse;
  readonly status: StatusResponse;
  readonly capabilities: CapabilitiesResponse;
  readonly seal: SealStatus | null;
  readonly pendingUsers: readonly User[] | null;
  readonly failedBackups: readonly BackupInfo[] | null;
  /** Join requests waiting for review (raft only; null when not answered). */
  readonly pendingJoins: readonly PendingJoinRequest[] | null;
  /** Shards with a leader / all shards, from the peer list (raft only). */
  readonly quorum: { readonly led: number; readonly total: number } | null;
}

async function optional<T>(p: Promise<T>): Promise<T | null> {
  try {
    return await p;
  } catch {
    return null;
  }
}

interface PeersShape {
  readonly shards?: readonly { readonly peers?: readonly { readonly isLeader?: boolean }[] }[];
}

/** Counts the shards that have a leader among their peers. */
export function quorumOf(peers: unknown): { led: number; total: number } | null {
  const shards = (peers as PeersShape | null)?.shards;
  if (!Array.isArray(shards)) return null;
  let led = 0;
  for (const s of shards) {
    if ((s.peers ?? []).some((p: { readonly isLeader?: boolean }) => p.isLeader === true)) led += 1;
  }
  return { led, total: shards.length };
}

/** The most user pages Home follows before it stops reading. */
const maxUserPages = 1000;

/**
 * Reads every page of the user list: a pending account past the first page
 * must still reach Home's action list. Without tenantId the node lists the
 * caller's own tenant.
 */
export async function listAllUsers(client: Client, tenantId?: string): Promise<User[]> {
  const out: User[] = [];
  for (let page = 1; page <= maxUserPages; page++) {
    const resp = await client.users.list(tenantId ? { tenantId, page } : { page });
    out.push(...(resp.users ?? []));
    if (!resp.hasMore || (resp.users ?? []).length === 0) break;
  }
  return out;
}

/**
 * Loads Home. Health, status and capabilities are required (their failure
 * is the page's error); the rest are optional and simply leave their row out.
 */
export async function loadHome(client: Client, raft: boolean): Promise<HomeData> {
  const [health, status, capabilities] = await Promise.all([
    client.admin.health(),
    client.admin.status(),
    client.admin.capabilities(),
  ]);
  const [seal, users, backups, peers, joins] = await Promise.all([
    optional(client.seal.status()),
    optional(listAllUsers(client)),
    optional(client.backups.list()),
    raft ? optional(client.admin.peers()) : Promise.resolve(null),
    raft ? optional(client.admin.listJoinRequests()) : Promise.resolve(null),
  ]);
  return {
    health,
    status,
    capabilities,
    seal,
    pendingUsers: users === null ? null : users.filter((u) => u.lifecycle === "pending"),
    failedBackups:
      backups === null ? null : (backups.backups ?? []).filter((b) => b.status === "failed"),
    pendingJoins: joins,
    quorum: peers === null ? null : quorumOf(peers),
  };
}

function plural(n: number, one: string, many: string): string {
  return n === 1 ? `1 ${one}` : `${n} ${many}`;
}

/** The "Needs your action" rows, most urgent first. */
export function actionItems(d: HomeData): ActionItem[] {
  const items: ActionItem[] = [];
  const seal = d.seal;
  if (seal !== null && seal.initialized && seal.sealed) {
    const waiting = seal.strategy === "shamir" && seal.sharesRequired > 0;
    items.push({
      id: "unseal",
      title: waiting ? "Provide unseal shares" : "Unseal the node",
      detail: waiting
        ? `${seal.sharesProvided} of ${seal.sharesRequired} shares received. Storage stays sealed until quorum.`
        : "Storage is sealed. Nothing can be read or written until it is unsealed.",
      view: "seal-manager",
    });
  }
  if (d.quorum !== null && d.quorum.led < d.quorum.total) {
    const lost = d.quorum.total - d.quorum.led;
    items.push({
      id: "quorum",
      title: `Restore quorum on ${plural(lost, "shard", "shards")}`,
      detail: "These shards have no leader and refuse writes.",
      view: "topology",
    });
  }
  if (d.pendingJoins !== null && d.pendingJoins.length > 0) {
    items.push({
      id: "pending-joins",
      title: `Review ${plural(d.pendingJoins.length, "join request", "join requests")}`,
      detail: d.pendingJoins
        .slice(0, 3)
        .map((j) => j.nodeUri || j.id)
        .join(", "),
      view: "cluster",
    });
  }
  if (d.pendingUsers !== null && d.pendingUsers.length > 0) {
    items.push({
      id: "pending-users",
      title: `Activate ${plural(d.pendingUsers.length, "pending user", "pending users")}`,
      detail: d.pendingUsers
        .slice(0, 3)
        .map((u) => u.username)
        .join(", "),
      view: "users",
      filter: "pending",
    });
  }
  if (d.failedBackups !== null && d.failedBackups.length > 0) {
    const last = d.failedBackups[0];
    items.push({
      id: "failed-backups",
      title: `Review ${plural(d.failedBackups.length, "failed backup", "failed backups")}`,
      detail: last?.errorMessage ? last.errorMessage : "A backup did not complete.",
      view: "backups",
      ...(last !== undefined ? { sheet: `backup-${last.id}` } : {}),
    });
  }
  return items;
}

/** The capability flags, in the order Home lists them. */
export function capabilityList(c: CapabilitiesResponse): { name: string; enabled: boolean }[] {
  return [
    { name: "Key value", enabled: c.kv },
    { name: "Revisions", enabled: c.mvcc },
    { name: "Transactions", enabled: c.transaction },
    { name: "Batch", enabled: c.batch },
    { name: "Watch", enabled: c.watch },
    { name: "Leases", enabled: c.lease },
    { name: "Indexes", enabled: c.index },
    { name: "Time series", enabled: c.timeSeries },
    { name: "Vectors", enabled: c.vector },
  ];
}
