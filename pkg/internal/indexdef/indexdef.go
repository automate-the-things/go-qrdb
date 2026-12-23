// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package indexdef holds the definition rules an index create handler
// applies when a key-order create rebuilds an existing index
// (docs/secondary-indexes/engineering.md). The engine and store create
// handlers share them; they are internal to the module, not API.
package indexdef

import (
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TextEncodingUpgrade reports whether a same-owner re-create that would
// otherwise leave existing as it is must rebuild it to move its text entries
// to index.TextEncodingVersion: the command carries the key-order flag, it
// names a text index, the handler knows existing's definition (known), and
// existing stores its entries at an older encoding.
//
// The comparison is one-way. A command without the flag never moves an index
// off the encoding it records: the proposer sets the flag from its own view
// of the feature, so an unflagged create prepared before activation can
// commit after a flagged re-create of the same index, and must not rebuild
// it back to the raw encoding (go-qrdb#2601).
func TextEncodingUpgrade(existing index.Index, known bool, opts protocol.IndexCreateOptions) bool {
	if !opts.KeyOrder || opts.Numeric || !known {
		return false
	}
	return index.TextEncodingOf(existing) != index.TextEncodingVersion
}

// RebuildOptions returns the options an encoding-only rebuild applies (see
// TextEncodingUpgrade): the existing definition cfg -- uniqueness,
// sparseness, value type, case folding and key prefix -- at
// index.TextEncodingVersion, with the command's owner, cap and flags.
//
// A same-owner re-create diverging in field or uniqueness is a no-op and the
// original definition wins; an encoding upgrade only rebuilds the entries the
// original definition holds. Rebuilding from the incoming command instead
// would let a re-create with the API default Unique=false drop a unique
// constraint (go-qrdb#2601). The caller keeps the existing field name too.
func RebuildOptions(cfg index.IndexConfig, opts protocol.IndexCreateOptions) protocol.IndexCreateOptions {
	opts.Unique = cfg.Unique || cfg.Type == index.IndexTypeUnique
	opts.Sparse = cfg.Sparse
	opts.Numeric = cfg.ValueType == index.IndexValueTypeNumeric
	opts.CaseInsensitive = !cfg.CaseSensitive
	opts.KeyPrefix = cfg.KeyPrefix
	opts.KeyOrder = true
	return opts
}

// Record returns the index-catalog record of a create of name over fieldName
// with opts: the payload a create handler decodes
// (protocol.DecodeIndexCreateOpts), the encoded command after its opcode
// byte. A create that applies another definition than its command carries
// records this one, so a fresh engine restores the definition it applied.
func Record(name, fieldName string, opts protocol.IndexCreateOptions) ([]byte, error) {
	cmd, err := protocol.EncodeIndexCreateOpts(name, fieldName, opts)
	if err != nil {
		return nil, err
	}
	return cmd[1:], nil
}

// KeepTextEncoding returns opts with the key-order flag set when existing
// already stores its text entries at index.TextEncodingVersion, so a create
// that rebuilds an existing index for another reason (a value type or key
// scope change) never moves it back to the raw encoding, whether or not the
// command carries the flag (go-qrdb#2601). A create of a new index takes the
// encoding the command asks for.
func KeepTextEncoding(existing index.Index, exists bool, opts protocol.IndexCreateOptions) protocol.IndexCreateOptions {
	if exists && index.TextEncodingOf(existing) == index.TextEncodingVersion {
		opts.KeyOrder = true
	}
	return opts
}

// UniqueConflict is the application error a unique create of the revised
// key-order form (protocol.IndexCreateOptions.KeyOrderRecord) answers when
// the records in its scope already hold two equal values: the create is
// refused before it stages any change, so the existing index, its entries
// and its catalog record stay as they were (docs/secondary-indexes/user.md,
// "Creating a unique index failed").
func UniqueConflict(name string) []byte {
	return protocol.EncodeAppError(protocol.AppErrorConflict, "unique index "+name+": existing records hold duplicate values")
}
