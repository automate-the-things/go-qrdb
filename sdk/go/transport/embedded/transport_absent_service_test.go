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

package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A transport built without a family's servicer reports a wiring defect, the
// same for every family: there is no longer a mode in which a family is
// absent by design.
func TestTransport_AbsentServiceIsAWiringDefect(t *testing.T) {
	tr := newExtTransport(t)
	var nse *NilServiceError
	if _, err := tr.LeaseGrant(t.Context(), 5); !errors.As(err, &nse) {
		t.Errorf("LeaseGrant: err = %T (%v), want *NilServiceError", err, err)
	}
	if _, err := tr.LockAcquire(t.Context(), &transport.LockAcquireRequest{Key: "k", HolderID: "h", TTL: 5}); !errors.As(err, &nse) {
		t.Errorf("LockAcquire: err = %T (%v), want *NilServiceError", err, err)
	}
	if _, err := tr.GetRevision(t.Context(), "k"); !errors.As(err, &nse) {
		t.Errorf("GetRevision: err = %T (%v), want *NilServiceError", err, err)
	}
	if _, err := tr.Embed(t.Context(), &transport.EmbedRequest{}); !errors.As(err, &nse) {
		t.Errorf("Embed: err = %T (%v), want *NilServiceError", err, err)
	}
	if _, err := tr.BatchEmbed(t.Context(), &transport.BatchEmbedRequest{}); !errors.As(err, &nse) {
		t.Errorf("BatchEmbed: err = %T (%v), want *NilServiceError", err, err)
	}
	if _, err := tr.ListEmbeddingModels(t.Context(), "openai"); !errors.As(err, &nse) {
		t.Errorf("ListEmbeddingModels: err = %T (%v), want *NilServiceError", err, err)
	}
}

// TestEmbedded_WithEmbeddingService_NilLeavesServiceAbsent checks that
// WithEmbeddingService(nil) does not install a typed-nil service: the
// transport still refuses embedding calls with NilServiceError.
func TestEmbedded_WithEmbeddingService_NilLeavesServiceAbsent(t *testing.T) {
	tr := newExtTransport(t, WithEmbeddingService(nil))
	_, err := tr.Embed(context.Background(), &transport.EmbedRequest{})
	var ne *NilServiceError
	if !errors.As(err, &ne) {
		t.Fatalf("expected NilServiceError, got %T: %v", err, err)
	}
}
