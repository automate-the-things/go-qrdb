// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// The rail's groups (docs/gui/design.md, Information architecture), shared
// by the rail and the command palette. Each page shows only when the server
// allowed the caller its read route (the connect-time probe); a refused
// (403) page is not offered, and a group left with no page is dropped.

import { isDesktop } from "@qrdb/sdk";
import {
  Activity,
  Archive,
  Binary,
  Building2,
  ChartLine,
  ClipboardList,
  FileText,
  Fingerprint,
  GitBranch,
  HardDrive,
  KeyRound,
  KeySquare,
  Layers,
  LayoutDashboard,
  Lock,
  MailPlus,
  Scale,
  Server,
  Settings as SettingsIcon,
  Shield,
  ShieldCheck,
  ShieldQuestion,
  UserRound,
  UsersRound,
  ScrollText,
} from "@lucide/svelte";
import type { AdminView } from "../../stores/navigation.svelte.ts";
import {
  adminViewAllowed,
  hasAdminViews,
  selfServiceViewGranted,
} from "../../stores/connection-manager.svelte.ts";
import type { IconComponent } from "../ui/types.ts";

export interface RailItem {
  readonly view: AdminView;
  readonly label: string;
  readonly icon: IconComponent;
}

export interface RailGroup {
  readonly id: string;
  /** Sentence case, as in the spec. */
  readonly title: string;
  readonly items: readonly RailItem[];
}

/** One entry of the command palette. */
export interface Command {
  readonly id: string;
  readonly label: string;
  /** Where it lives, e.g. the rail group ("Access"). */
  readonly group: string;
  readonly icon?: IconComponent | undefined;
  readonly run: () => void;
}

/** The rail's page groups for one server, filtered to what it allows. */
export function railGroups(
  profileId: string,
  serverMode: "standalone" | "raft",
  profileType: "embedded" | "external",
): RailGroup[] {
  // The caller's own page: identity-gated, so every authenticated caller,
  // a plain user with no admin view included, is offered it.
  const you: RailGroup = {
    id: "you",
    title: "You",
    items: [{ view: "my-permissions", label: "My permissions", icon: ShieldCheck }],
  };
  if (!hasAdminViews(profileId)) {
    // A caller that administers nothing still runs its own tenant's keyring
    // when its role holds dek:status (and dek:rotate): it keeps the Tenant
    // keys page, outside any admin section (see selfServiceViewGranted).
    if (!selfServiceViewGranted(profileId, "tenant-keys")) return [you];
    return [
      {
        id: "keys",
        title: "Keys and seal",
        items: [{ view: "tenant-keys", label: "Tenant keys", icon: KeySquare }],
      },
      you,
    ];
  }
  const groups: RailGroup[] = [
    {
      id: "home",
      title: "Home",
      items: [{ view: "dashboard", label: "Home", icon: LayoutDashboard }],
    },
    {
      id: "databases",
      title: "Databases",
      items: [
        { view: "databases", label: "Databases", icon: HardDrive },
        { view: "volume-pools", label: "Volume Pools", icon: Layers },
      ],
    },
    {
      id: "access",
      title: "Access",
      items: [
        { view: "tenants", label: "Tenants", icon: Building2 },
        { view: "users", label: "Users", icon: UserRound },
        { view: "invitations", label: "Invitations", icon: MailPlus },
        { view: "roles", label: "Roles", icon: Shield },
        { view: "groups", label: "Groups", icon: UsersRound },
        { view: "policies", label: "Policies", icon: ScrollText },
        { view: "auth-factors", label: "Auth Factors", icon: Fingerprint },
        { view: "certificates", label: "Certificates", icon: FileText },
        { view: "authorize", label: "Authorize", icon: ShieldQuestion },
      ],
    },
    {
      id: "keys",
      title: "Keys and seal",
      items: [
        { view: "seal-manager", label: "Seal Manager", icon: Lock },
        { view: "credentials", label: "Credentials", icon: KeyRound },
        { view: "tenant-keys", label: "Tenant keys", icon: KeySquare },
      ],
    },
    ...(serverMode === "raft"
      ? [
          {
            id: "cluster",
            title: "Cluster",
            items: [
              { view: "cluster" as const, label: "Cluster", icon: Server },
              { view: "topology" as const, label: "Topology", icon: GitBranch },
              { view: "rebalance" as const, label: "Rebalance", icon: Scale },
            ],
          },
        ]
      : []),
    {
      id: "operations",
      title: "Operations",
      items: [
        { view: "backups", label: "Backups", icon: Archive },
        { view: "audit-log", label: "Audit Log", icon: ClipboardList },
        { view: "metrics", label: "Metrics", icon: ChartLine },
        { view: "embeddings", label: "Embeddings", icon: Binary },
        { view: "settings", label: "Settings", icon: SettingsIcon },
        // Only an external profile has a qrdbd OS process to start and stop.
        ...(isDesktop() && profileType === "external"
          ? [{ view: "daemon" as const, label: "Daemon", icon: Activity }]
          : []),
      ],
    },
  ];
  return [
    ...groups
      .map((g) => ({ ...g, items: g.items.filter((i) => adminViewAllowed(profileId, i.view)) }))
      .filter((g) => g.items.length > 0),
    you,
  ];
}
