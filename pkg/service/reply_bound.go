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

package service

// MaxReplyBytes is the largest encoded reply one node relays to another: the
// gRPC replica forwarder receives no reply larger than this, and a
// transaction whose reply could exceed it is refused before any of its writes
// is staged (TxnReadResultTooLargeError), so a transaction never commits on
// one node and then fails to deliver its result through another. It is a
// constant, not node configuration: a transaction is applied on every
// replica, and every replica must refuse the same transaction at the same
// log position.
const MaxReplyBytes = 4 << 20

// The protobuf encoding of a TransactionResponse is bounded by
// TxnReplyHeaderBytes, plus TxnReplyOpBytes for each op of the branch that
// ran, plus TxnReplyKVBytes and the key and value bytes for each key a read
// answers. Each figure is the largest its fields can encode to: a tag byte
// and a ten-byte varint for every int64, two bytes for a bool, and a tag
// byte and a five-byte length for every embedded message and bytes field.
const (
	// TxnReplyHeaderBytes covers the response's succeeded and revision.
	TxnReplyHeaderBytes = 2 + 11
	// TxnReplyOpBytes covers one OpResponse's framing, count and succeeded.
	TxnReplyOpBytes = 6 + 11 + 2
	// TxnReplyKVBytes covers one KeyValue's framing, its key and value
	// headers, and its four revision, version and lease fields.
	TxnReplyKVBytes = 6 + 6 + 6 + 4*11
)
