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

// Package vanguardprobe reproduces the blocker that keeps pkg/api/grpcweb
// hand-rolled (#1151, docs/api-server/architecture.md): a gRPC service
// served through connectrpc.com/vanguard/vanguardgrpc runs outside the
// grpc.Server's interceptor chain, and its handler's peer carries no TLS
// state, so the client certificate qrdb authenticates is lost.
//
// Each test asserts the behaviour of the pinned vanguard release and fails,
// naming #1151 step 3, the day a release no longer has it. `make
// check-vanguard-probe` runs it; it is the check to run at every vanguard
// release. The probe is a module of its own so that vanguard never enters
// the database's module graph, and no root `./...` pattern or `make test`
// reaches it.
package vanguardprobe
