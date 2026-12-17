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

// IndexTextEncodingChanged reports whether a same-owner re-create must
// rebuild existing because the command asks for its text entries in another
// encoding than existing stores them at. Like a value-type change, the
// rebuild clears the old entries and backfills from the records, so an index
// is never read in an encoding its entries were not written in. A numeric
// index has no text entries.
func IndexTextEncodingChanged(existing index.Index, opts protocol.IndexCreateOptions) bool {
	if IndexCreateValueType(opts) == index.IndexValueTypeNumeric {
		return false
	}
	return index.TextEncodingOf(existing) != IndexCreateTextEncoding(opts)
}

// indexDefinition is an index that reports the definition it was built from
// (index.StoragePebbleIndex).
type indexDefinition interface {
	Config() index.IndexConfig
}

// hasDefinition reports whether existing reports the definition it was built
// from; an encoding-only rebuild keeps that definition, so an index that does
// not report one is never rebuilt by that path
// (indexdef.TextEncodingUpgrade).
func hasDefinition(existing index.Index) bool {
	_, ok := existing.(indexDefinition)
	return ok
}

// definitionOf returns the definition existing was built from, the zero
// config when it does not report one (hasDefinition).
func definitionOf(existing index.Index) index.IndexConfig {
	if def, ok := existing.(indexDefinition); ok {
		return def.Config()
	}
	return index.IndexConfig{}
}
