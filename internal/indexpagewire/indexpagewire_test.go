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

package indexpagewire

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

func TestLimit_RoundTrip(t *testing.T) {
	for _, want := range []index.PageLimitError{
		{Limit: 0, Max: index.MaxPageLimit},
		{Limit: -1, Max: index.MaxPageLimit},
		{Limit: index.MaxPageLimit + 1, Max: index.MaxPageLimit},
	} {
		if got := Limit(LimitMetadata(&want)); *got != want {
			t.Errorf("Limit() = %+v, want %+v", *got, want)
		}
	}
}

// A number no server sends must not lose the client its typed refusal.
func TestLimit_MalformedNumbersAreZero(t *testing.T) {
	for _, md := range []map[string]string{
		nil,
		{keyLimit: "many", keyMax: ""},
		{keyLimit: "99999999999999999999999", keyMax: "1.5"},
	} {
		if got := Limit(md); *got != (index.PageLimitError{}) {
			t.Errorf("Limit(%v) = %+v, want zero numbers", md, *got)
		}
	}
}

func TestInvalidPosition_RoundTrip(t *testing.T) {
	want := index.InvalidPagePositionError{IndexName: "by-age"}
	if got := InvalidPosition(InvalidPositionMetadata(&want)); *got != want {
		t.Errorf("InvalidPosition() = %+v, want %+v", *got, want)
	}
}

func TestUnsupported_RoundTrip(t *testing.T) {
	for _, want := range []index.PageUnsupportedError{
		{IndexName: "by-age"},
		{IndexName: "by-age", Reason: "compound index"},
	} {
		md := UnsupportedMetadata(&want)
		if _, ok := md[keyReason]; ok != (want.Reason != "") {
			t.Errorf("UnsupportedMetadata(%+v) = %v: the reason is sent only when known", want, md)
		}
		if got := Unsupported(md); *got != want {
			t.Errorf("Unsupported() = %+v, want %+v", *got, want)
		}
	}
}
