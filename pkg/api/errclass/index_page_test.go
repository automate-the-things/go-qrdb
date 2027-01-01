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
