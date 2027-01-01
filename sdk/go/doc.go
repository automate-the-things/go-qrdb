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

// Package sdk provides the official Go client SDK for QRDB, a distributed
// key-value database built on QuicRaft consensus. The SDK supports multiple
// transport mechanisms including REST (HTTP/2), gRPC, and embedded
// (in-process) transports.
//
// The SDK follows a transport-agnostic design where callers interact with
// a unified Client interface regardless of the underlying communication
// mechanism. Transports are pluggable and configured through functional
// options.
//
// Basic usage with the REST transport:
//
//	import (
//	    sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
//	    "github.com/jeremyhahn/go-qrdb/sdk/go/transport"
//	    "github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
//	)
//
//	rt, err := rest.New(transport.WithAddress("https://localhost:63002"))
//	if err != nil { ... }
//
//	client := sdk.NewClient(rt)
//	defer client.Close()
//
//	err = client.KV().Put(ctx, "hello", []byte("world"))
//	val, err := client.KV().Get(ctx, "hello")
//
// # Embedded DAO stores
//
// An application that owns its storage builds DAOs without a server:
// NewEmbeddedKVStore runs the KV engine in process over a storage.Storage
// (for example storage.NewPebbleStorage from sdk/go/storage), maintaining
// secondary indexes atomically on every Put and Delete. One that holds the
// service layer instead adapts it with sdk/go/server's NewServiceKVStore,
// which lives there so a caller of this package alone links no server
// package. Entities declare
// compound indexes as CompoundIndexDef values through CompoundIndexRegisterer,
// and IndexQueryRequest, IndexScanRequest, CompoundIndexQueryRequest and
// CompoundIndexScanRequest name the index lookups, so an embedder such as
// go-signal imports nothing under go-qrdb/pkg.
package sdk
