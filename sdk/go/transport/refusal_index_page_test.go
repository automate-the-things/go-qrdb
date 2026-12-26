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

package transport

import (
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/indexpagewire"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// TestRefusalError_PageErrors pins that each index page refusal rebuilds the
// pkg/index error a caller matches with errors.As, fields included.
func TestRefusalError_PageErrors(t *testing.T) {
	limit := &index.PageLimitError{Limit: 1001, Max: 1000}
	position := &index.InvalidPagePositionError{IndexName: "by-age"}
	unsupported := &index.PageUnsupportedError{IndexName: "by-age", Reason: "compound index"}
	noReason := &index.PageUnsupportedError{IndexName: "by-age"}
	for _, tc := range []struct {
		name   string
		reason string
		md     map[string]string
		want   error
	}{
		{"limit", indexpagewire.ReasonLimit, indexpagewire.LimitMetadata(limit), limit},
		{"position", indexpagewire.ReasonInvalidPosition, indexpagewire.InvalidPositionMetadata(position), position},
		{"unsupported", indexpagewire.ReasonUnsupported, indexpagewire.UnsupportedMetadata(unsupported), unsupported},
		{"unsupported, no reason", indexpagewire.ReasonUnsupported, indexpagewire.UnsupportedMetadata(noReason), noReason},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := RefusalError(tc.reason, tc.md)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("RefusalError(%q) = %#v, want %#v", tc.reason, got, tc.want)
			}
			if got.Error() != tc.want.Error() {
				t.Errorf("text = %q, want %q", got, tc.want)
			}
		})
	}
}
