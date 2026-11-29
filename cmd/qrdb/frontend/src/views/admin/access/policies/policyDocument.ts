// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// The ABAC policy document as the policy sheet edits it: JSON text of
// pkg/auth/abac.Policy, keys exactly as the server reads them.

import type { AbacPolicy } from "@qrdb/sdk";

/** The document a new policy starts from. */
export function newPolicyDocument(tenant: string): string {
  const policy: AbacPolicy = {
    apiVersion: "abac.qrdb.io/v1",
    kind: "Policy",
    metadata: { name: "", tenant, description: "" },
    spec: {
      enabled: true,
      subjects: { roles: [] },
      rules: [{ name: "", effect: "allow", actions: [], resources: [] }],
    },
  };
  return formatPolicy(policy);
}

/** The document text of a stored policy, without its server timestamps. */
export function formatPolicy(policy: AbacPolicy): string {
  const { created: _created, updated: _updated, ...metadata } = policy.metadata;
  return JSON.stringify({ ...policy, metadata }, null, 2);
}

/** A parsed document, or the reason it cannot be sent. */
export type ParsedPolicy = { ok: true; policy: AbacPolicy } | { ok: false; error: string };

/** Parses and checks the fields the server requires before sending. */
export function parsePolicy(text: string): ParsedPolicy {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch (err: unknown) {
    return { ok: false, error: `The document is not valid JSON: ${err instanceof Error ? err.message : String(err)}` };
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return { ok: false, error: "The document must be a JSON object." };
  }
  const p = value as Partial<AbacPolicy>;
  if (typeof p.metadata?.name !== "string" || p.metadata.name.trim() === "") {
    return { ok: false, error: "Enter a policy name in metadata.name." };
  }
  if (!Array.isArray(p.spec?.rules) || p.spec.rules.length === 0) {
    return { ok: false, error: "Add at least one rule to spec.rules." };
  }
  return { ok: true, policy: value as AbacPolicy };
}

/** Whether a policy is enabled (the server treats an absent flag as on). */
export function policyEnabled(policy: AbacPolicy): boolean {
  return policy.spec.enabled !== false;
}
