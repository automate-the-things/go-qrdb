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
