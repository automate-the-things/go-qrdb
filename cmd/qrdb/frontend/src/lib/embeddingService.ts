// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import type { Client } from "@qrdb/sdk";

/** The text of an error that says the server has no embedding service. */
const ABSENT_TEXT =
  /must not be nil|\b501\b|not implemented|\bunimplemented\b|unknown method|does not implement the embedding service/i;

/**
 * Reports whether err says the server has no embedding service, as an answer
 * to a call that names no provider. The server registers the embedding routes
 * only when a provider is configured, so such a call is answered:
 *
 * - over REST, 404 (the route is not registered) or 501;
 * - by the SDK, NotImplementedError;
 * - by the desktop binding, the embedded NilServiceError ("... must not be
 *   nil") or the transport's "does not implement the embedding service";
 * - over gRPC or QUIC, Unimplemented or "unknown method".
 *
 * A 404 on a call that names a provider means the provider is unknown, not
 * that the service is absent, so the caller passes namedProvider and the 404
 * is then not absence. Any other failure (a refusal, an unreachable provider)
 * leaves the service present, so the page can show it.
 */
export function isEmbeddingServiceAbsent(err: unknown, namedProvider = false): boolean {
  if (typeof err === "string") return ABSENT_TEXT.test(err);
  if (typeof err !== "object" || err === null) return false;
  const e = err as { name?: unknown; statusCode?: unknown; status?: unknown; message?: unknown };
  if (e.name === "NotImplementedError" || e.name === "NilServiceError") return true;
  const status = typeof e.statusCode === "number" ? e.statusCode : e.status;
  if (status === 501) return true;
  if (status === 404) return !namedProvider;
  const msg = typeof e.message === "string" ? e.message : "";
  return ABSENT_TEXT.test(msg);
}

/**
 * Asks the server for its default provider's models and reports whether it
 * has an embedding service. Only an answer that says the service is absent
 * (see {@link isEmbeddingServiceAbsent}) reports false.
 */
export async function probeEmbeddingService(client: Client): Promise<boolean> {
  try {
    await client.embedding.listModels();
    return true;
  } catch (err) {
    return !isEmbeddingServiceAbsent(err);
  }
}

/** The HTTP status an SDK error carries, or 0 when it carries none. */
export function errorStatus(err: unknown): number {
  if (typeof err !== "object" || err === null) return 0;
  const e = err as { statusCode?: unknown; status?: unknown };
  if (typeof e.statusCode === "number") return e.statusCode;
  if (typeof e.status === "number") return e.status;
  return 0;
}

/**
 * The text the embeddings page shows for a failed call. A 403 names the
 * permission the caller lacks; a 503 says the provider is unreachable and
 * nothing was kept; a 404 on a call that names a provider says the provider
 * is not configured. Any other error shows its own text.
 */
export function embeddingErrorText(
  err: unknown,
  permission: "embedding:embed" | "embedding:list_models",
  provider: string,
): string {
  const msg = err instanceof Error ? err.message : String(err);
  switch (errorStatus(err)) {
    case 403:
      return `Permission denied: this needs ${permission}. ${msg}`;
    case 503:
      return `The embedding provider is unreachable; no results were kept. ${msg}`;
    case 404:
      if (provider !== "") return `Provider "${provider}" was not found on this server. ${msg}`;
      return msg;
    default:
      return msg;
  }
}
