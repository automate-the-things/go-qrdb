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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package grpc

import "google.golang.org/grpc"

// testhelpers_test.go holds test helpers shared across build-tag boundaries
// inside this package.
//
// newGRPCServer used to live in grpc_new_coverage_test.go, whose constraint is
// this same tag set plus `!integration`, while its caller grpc_coverage6_test.go
// carries the tag set WITHOUT that clause — so under BUILD_TAGS+integration the
// helper vanished and the package stopped typechecking (#203). This file
// carries the union of the callers' constraints, which is the tag set alone: a
// helper's constraint must be a SUPERSET of every caller's.
func newGRPCServer() *grpc.Server {
	return grpc.NewServer()
}
