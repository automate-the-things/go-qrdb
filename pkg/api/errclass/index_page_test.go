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

package errclass

import (
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/indexpagewire"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The index service returns a page error bare (the limit) or inside
// ReadError, whose own row is a server fault, so each page error's row must
// win through that wrapper.
func TestClassify_PageErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"limit", &index.PageLimitError{Limit: 0, Max: index.MaxPageLimit}, InvalidArgument},
		{"position", &index.InvalidPagePositionError{IndexName: "by-age"}, InvalidArgument},
		{"unsupported", &index.PageUnsupportedError{IndexName: "by-age", Reason: "compound index"}, FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(wrapped{tc.err}); got != tc.want {
				t.Errorf("Classify(bare) = %s, want %s", got, tc.want)
			}
			if got := Classify(wrapped{&service.ReadError{Err: tc.err}}); got != tc.want {
				t.Errorf("Classify(inside ReadError) = %s, want %s", got, tc.want)
			}
		})
	}
}

// Each page error travels as its own reason and rebuilds, through the
// client's decoder, into the same type with the same fields.
func TestRefusal_PageErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		reason string
		md     map[string]string
	}{
		{"limit", &index.PageLimitError{Limit: -3, Max: 1000}, indexpagewire.ReasonLimit,
			map[string]string{"limit": "-3", "max": "1000"}},
		{"position", &index.InvalidPagePositionError{IndexName: "by-age"}, indexpagewire.ReasonInvalidPosition,
			map[string]string{"index": "by-age"}},
		{"unsupported", &index.PageUnsupportedError{IndexName: "by-age", Reason: "compound index"}, indexpagewire.ReasonUnsupported,
			map[string]string{"index": "by-age", "reason": "compound index"}},
		{"unsupported, no reason", &index.PageUnsupportedError{IndexName: "by-age"}, indexpagewire.ReasonUnsupported,
			map[string]string{"index": "by-age"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, err := range []error{tc.err, &service.ReadError{Err: tc.err}} {
				reason, md, ok := Refusal(&wrappedError{err})
				if !ok || reason != tc.reason {
					t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, tc.reason)
				}
				if !reflect.DeepEqual(md, tc.md) {
					t.Errorf("Refusal() metadata = %v, want %v", md, tc.md)
				}
				if got := transport.RefusalError(reason, md); !reflect.DeepEqual(got, tc.err) {
					t.Errorf("the client rebuilds %#v, want %#v", got, tc.err)
				}
			}
		})
	}
}

// A page error joined to a condition of another class must not reach the
// client as the page error.
func TestRefusal_PageErrorUnderAnotherClassCarriesNone(t *testing.T) {
	for _, page := range []error{
		&index.PageLimitError{Limit: 0, Max: 1000},
		&index.InvalidPagePositionError{IndexName: "by-age"},
		&index.PageUnsupportedError{IndexName: "by-age"},
	} {
		err := errors.Join(storage.ErrStorageClosed, page)
		if got := Classify(err); got != Unavailable {
			t.Fatalf("Classify(%v) = %s, want %s", err, got, Unavailable)
		}
		if reason, _, ok := Refusal(err); ok {
			t.Errorf("Refusal(%v) = %q, want none", err, reason)
		}
	}
}

// comparedError counts the errors.Is comparisons made against it, which is
// how a classification pass over it shows.
type comparedError struct{ compared int }

func (e *comparedError) Error() string { return "compared" }

func (e *comparedError) Is(error) bool {
	e.compared++
	return false
}

// An error that holds no page error is not classified to find that out: every
// refusal a server encodes passes through indexPageRefusal.
func TestIndexPageRefusal_ClassifiesOnlyAPageError(t *testing.T) {
	other := &comparedError{}
	if reason, _, ok := indexPageRefusal(other); ok {
		t.Fatalf("indexPageRefusal() = %q, want none", reason)
	}
	if other.compared != 0 {
		t.Errorf("an error that is no page error was classified: %d comparisons", other.compared)
	}
	Classify(other)
	if other.compared == 0 {
		t.Error("Classify compared nothing, so this test cannot see a classification")
	}
}
