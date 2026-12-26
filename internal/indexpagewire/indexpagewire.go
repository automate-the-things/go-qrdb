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

// Package indexpagewire is the structured-refusal form of the typed errors of
// an index page read (SPEC row index-paging). The server (pkg/api/errclass)
// encodes them and the client (sdk/go/transport) decodes them; neither side
// exports the wire form, so the only public face of a refused page is the
// *index.PageLimitError, *index.InvalidPagePositionError or
// *index.PageUnsupportedError the client decodes.
package indexpagewire

import (
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// Structured-refusal reasons of a refused index page.
const (
	// ReasonLimit names *index.PageLimitError: the limit is outside the
	// range the server accepts.
	ReasonLimit = "INDEX_PAGE_LIMIT"
	// ReasonInvalidPosition names *index.InvalidPagePositionError: the
	// position to continue after is not one of the named index.
	ReasonInvalidPosition = "INDEX_PAGE_INVALID_POSITION"
	// ReasonUnsupported names *index.PageUnsupportedError: the index cannot
	// be read one page at a time.
	ReasonUnsupported = "INDEX_PAGE_UNSUPPORTED"
)

// Metadata keys of the refusals.
const (
	keyLimit  = "limit"
	keyMax    = "max"
	keyIndex  = "index"
	keyReason = "reason"
)

// LimitMetadata returns the structured-refusal metadata of e.
func LimitMetadata(e *index.PageLimitError) map[string]string {
	return map[string]string{
		keyLimit: strconv.Itoa(e.Limit),
		keyMax:   strconv.Itoa(e.Max),
	}
}

// Limit rebuilds the error LimitMetadata encoded. A number that is missing or
// malformed decodes as zero, so the client still gets the typed refusal.
func Limit(md map[string]string) *index.PageLimitError {
	return &index.PageLimitError{Limit: number(md[keyLimit]), Max: number(md[keyMax])}
}

// InvalidPositionMetadata returns the structured-refusal metadata of e.
func InvalidPositionMetadata(e *index.InvalidPagePositionError) map[string]string {
	return map[string]string{keyIndex: e.IndexName}
}

// InvalidPosition rebuilds the error InvalidPositionMetadata encoded.
func InvalidPosition(md map[string]string) *index.InvalidPagePositionError {
	return &index.InvalidPagePositionError{IndexName: md[keyIndex]}
}

// UnsupportedMetadata returns the structured-refusal metadata of e. The
// reason text is left out when the error gives none.
func UnsupportedMetadata(e *index.PageUnsupportedError) map[string]string {
	md := map[string]string{keyIndex: e.IndexName}
	if e.Reason != "" {
		md[keyReason] = e.Reason
	}
	return md
}

// Unsupported rebuilds the error UnsupportedMetadata encoded.
func Unsupported(md map[string]string) *index.PageUnsupportedError {
	return &index.PageUnsupportedError{IndexName: md[keyIndex], Reason: md[keyReason]}
}

// number parses a decimal metadata value, or returns zero.
func number(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0
	}
	return n
}
