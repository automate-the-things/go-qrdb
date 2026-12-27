//go:build qrdb_vector

// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

package rag

import (
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/embedding"
)

// incompleteReplyError is returned when the embedding provider's reply does not
// hold exactly one non-empty vector for each chunk. It unwraps to
// embedding.EmptyResponseError.
type incompleteReplyError struct {
	// reason names what is wrong with the reply.
	reason string
}

// Error implements the error interface.
func (e *incompleteReplyError) Error() string {
	return "incomplete embeddings returned: " + e.reason
}

// Unwrap returns embedding.EmptyResponseError for errors.As support.
func (e *incompleteReplyError) Unwrap() error {
	return &embedding.EmptyResponseError{}
}

// checkEmbeddings returns an error unless resp holds exactly one non-empty
// vector for each of count chunks.
func checkEmbeddings(resp *BatchEmbedResponse, count int) error {
	if resp == nil {
		return &incompleteReplyError{reason: "no reply"}
	}
	if len(resp.Embeddings) != count {
		return &incompleteReplyError{reason: fmt.Sprintf("%d vectors for %d chunks", len(resp.Embeddings), count)}
	}
	for i, vec := range resp.Embeddings {
		if len(vec) == 0 {
			return &incompleteReplyError{reason: fmt.Sprintf("no vector for chunk %d", i)}
		}
	}
	return nil
}
