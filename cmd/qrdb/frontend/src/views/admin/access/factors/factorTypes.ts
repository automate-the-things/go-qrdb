// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// The sign-in factor types a user can hold (pkg/auth/factors.go) and the
// helpers the factor page and sheet share.

import type { Option } from "../../../../components/ui";

/** The factor types, as the server names them. */
export const FACTOR_TYPE_OPTIONS: readonly Option[] = [
  { value: "mtls", label: "Client certificate (mTLS)" },
  { value: "fido2", label: "Security key (FIDO2)" },
  { value: "piv", label: "Smart card (PIV)" },
  { value: "pkcs11", label: "Hardware token (PKCS#11)" },
];

/** A factor timestamp for display, or a dash when there is none. */
export function factorTime(iso: string | undefined): string {
  if (iso === undefined || iso === "") return "—";
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
}

/** Whether text is standard base64 (the credential's wire form). */
export function isBase64(text: string): boolean {
  return /^[A-Za-z0-9+/]+={0,2}$/.test(text) && text.length % 4 === 0;
}
