// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package rest

import "github.com/jeremyhahn/go-qrdb/pkg/service"

// ServiceRegistry resolves per-(tenant, database) service instances for
// data-plane request routing. It is the REST-package alias of the
// transport-neutral service.Registry so that the same registry implementation
// is shared by every API protocol (REST, gRPC, Unix, QUIC, MCP) without
// duplicating the namespace/resolve logic.
//
// Implementations must be safe for concurrent use.
type ServiceRegistry = service.Registry
