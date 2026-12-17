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

package engine

import (
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// IndexCreateValueType returns the term encoding an index create command
// asks for: numeric when the command carries the numeric flag, string
// otherwise.
//
// Every create handler records it beside the index, because it is the one
// part of a definition a same-owner re-create does not leave to the original.
// A create naming an index that already exists under the same owner is
// otherwise an idempotent no-op; when the value type differs, the handler
// rebuilds the index -- clear, then backfill -- at the requested type. A
// field indexed as a string before it was declared numeric would otherwise
// keep string terms, whose byte order is not numeric order, under a caller
// planning numeric ranges over it. Since the rebuild is a deterministic step
// of the apply path, every replica reaches the same index whether it replays
// the original create or restored past it.
func IndexCreateValueType(opts protocol.IndexCreateOptions) index.IndexValueType {
	if opts.Numeric {
		return index.IndexValueTypeNumeric
	}
	return index.IndexValueTypeString
}

// IndexCreateTextEncoding returns the text entry encoding an index create
// command asks for: index.TextEncodingVersion when the command carries the
// key-order flag (protocol.IndexCreateOptions.KeyOrder), 0 -- the raw value,
// what every create before the flag built -- otherwise.
func IndexCreateTextEncoding(opts protocol.IndexCreateOptions) int {
	if opts.KeyOrder {
		return index.TextEncodingVersion
	}
	return 0
}

// indexDefinition is an index that reports the definition it was built
// from.
type indexDefinition interface {
	Config() index.IndexConfig
}

// IndexTextEncodingUpgrade reports whether a same-owner re-create that would
// otherwise leave existing as it is must rebuild it to move its text entries
// to index.TextEncodingVersion: the command carries the key-order flag, it
// names a text index, and existing stores its entries at an older encoding.
//
// The comparison is one-way. A command without the flag never moves an index
// off the encoding it records: the proposer sets the flag from its own view
// of featuregate.IndexKeyOrder, so an unflagged create prepared before
// activation, or on a member yet to observe it, can commit after a flagged
// re-create of the same index, and must not rebuild it back to the raw
// encoding (go-qrdb#2601). A numeric index has no text entries, and an index
// that does not report its definition is never rebuilt by this path.
func IndexTextEncodingUpgrade(existing index.Index, opts protocol.IndexCreateOptions) bool {
	if !opts.KeyOrder || IndexCreateValueType(opts) == index.IndexValueTypeNumeric {
		return false
	}
	if _, ok := existing.(indexDefinition); !ok {
		return false
	}
	return index.TextEncodingOf(existing) != index.TextEncodingVersion
}

// IndexEncodingRebuildOptions returns the options an encoding-only rebuild of
// existing applies (see IndexTextEncodingUpgrade): existing's own definition
// -- uniqueness, sparseness, value type, case folding and key prefix -- at
// index.TextEncodingVersion, with the command's owner, cap and flags.
//
// A same-owner re-create diverging in field or uniqueness is a no-op and the
// original definition wins; an encoding upgrade only rebuilds the entries the
// original definition holds. Rebuilding from the incoming command instead
// would let a re-create with the API default Unique=false drop a unique
// constraint, or move the index to another field or case folding
// (go-qrdb#2601). The caller keeps the existing field name too.
func IndexEncodingRebuildOptions(existing index.Index, opts protocol.IndexCreateOptions) protocol.IndexCreateOptions {
	def, ok := existing.(indexDefinition)
	if !ok {
		return opts
	}
	cfg := def.Config()
	return protocol.IndexCreateOptions{
		Unique:          cfg.Unique || cfg.Type == index.IndexTypeUnique,
		Sparse:          cfg.Sparse,
		Numeric:         cfg.ValueType == index.IndexValueTypeNumeric,
		CaseInsensitive: !cfg.CaseSensitive,
		KeyPrefix:       cfg.KeyPrefix,
		Owner:           opts.Owner,
		MaxIndexes:      opts.MaxIndexes,
		Rescope:         opts.Rescope,
		Catalog:         opts.Catalog,
		KeyOrder:        true,
	}
}

// IndexCreateRecord returns the index-catalog record of a create of name
// over fieldName with opts: the payload an index create handler decodes
// (protocol.DecodeIndexCreateOpts), which is the encoded command after its
// opcode byte. A create that applies another definition than its command
// carries (IndexEncodingRebuildOptions, IndexKeepTextEncoding) records this
// one, so a fresh engine restores the definition the create applied.
func IndexCreateRecord(name, fieldName string, opts protocol.IndexCreateOptions) ([]byte, error) {
	cmd, err := protocol.EncodeIndexCreateOpts(name, fieldName, opts)
	if err != nil {
		return nil, err
	}
	return cmd[1:], nil
}

// IndexKeepTextEncoding returns opts with the key-order flag set when
// existing already stores its text entries at index.TextEncodingVersion, so
// a create that rebuilds an existing index for another reason (a value type
// or key scope change) never moves it back to the raw encoding, whether or
// not the command carries the flag (go-qrdb#2601). A create of a new index
// takes the encoding the command asks for.
func IndexKeepTextEncoding(existing index.Index, exists bool, opts protocol.IndexCreateOptions) protocol.IndexCreateOptions {
	if exists && index.TextEncodingOf(existing) == index.TextEncodingVersion {
		opts.KeyOrder = true
	}
	return opts
}
