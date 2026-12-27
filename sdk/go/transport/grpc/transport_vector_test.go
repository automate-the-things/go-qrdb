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

package grpc

import (
	"errors"
	"testing"
)

func TestGRPCVector_ErrorTypes(t *testing.T) {
	inner := errors.New("inner")

	cases := []struct {
		name string
		err  error
		want string
	}{
		{"vectorIDParseError", &vectorIDParseError{ID: "abc", Err: inner},
			"grpc transport: failed to parse vector ID abc: inner"},
		{"metadataJSONMarshalError", &metadataJSONMarshalError{Err: inner},
			"grpc transport: failed to marshal metadata JSON: inner"},
		{"metadataJSONUnmarshalError", &metadataJSONUnmarshalError{Err: inner},
			"grpc transport: failed to unmarshal metadata JSON: inner"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.err.Error(); got != c.want {
				t.Fatalf("Error() = %q, want %q", got, c.want)
			}
			if !errors.Is(c.err, inner) {
				t.Fatal("Unwrap does not return the wrapped error")
			}
		})
	}
}

func TestGRPCVector_IDFormatting(t *testing.T) {
	for _, id := range []uint64{0, 42, ^uint64(0)} {
		s := fmtVectorID(id)
		got, err := parseVecID(s)
		if err != nil || got != id {
			t.Fatalf("parseVecID(fmtVectorID(%d)) = %d, %v", id, got, err)
		}
	}
	if got := fmtVectorID(42); got != "42" {
		t.Fatalf("fmtVectorID(42) = %q", got)
	}
	if got, err := parseVecID(""); got != 0 || err != nil {
		t.Fatalf("parseVecID(\"\") = %d, %v", got, err)
	}
	_, err := parseVecID("not-a-number")
	var pe *vectorIDParseError
	if !errors.As(err, &pe) || pe.ID != "not-a-number" {
		t.Fatalf("parseVecID(invalid) error = %T %v", err, err)
	}
}

func TestGRPCVector_MarshalHelpers(t *testing.T) {
	t.Run("StringMapJSON", func(t *testing.T) {
		if s, err := marshalStringMapJSON(nil); err != nil || s != "" {
			t.Fatalf("empty: got %q %v", s, err)
		}
		if s, err := marshalStringMapJSON(map[string]string{"k": "v"}); err != nil || s != `{"k":"v"}` {
			t.Fatalf("non-empty: got %q %v", s, err)
		}
	})
	t.Run("InterfaceMapJSON", func(t *testing.T) {
		if s, err := marshalInterfaceMapJSON(nil); err != nil || s != "" {
			t.Fatalf("empty: got %q %v", s, err)
		}
		if s, err := marshalInterfaceMapJSON(map[string]interface{}{"k": "v"}); err != nil || s != `{"k":"v"}` {
			t.Fatalf("non-empty: got %q %v", s, err)
		}
		_, err := marshalInterfaceMapJSON(map[string]interface{}{"k": make(chan int)})
		var me *metadataJSONMarshalError
		if !errors.As(err, &me) {
			t.Fatalf("unmarshallable value: error = %T %v", err, err)
		}
	})
	t.Run("UnmarshalInterfaceMapJSON", func(t *testing.T) {
		if m, err := unmarshalInterfaceMapJSON(""); err != nil || m != nil {
			t.Fatalf("empty: got %v %v", m, err)
		}
		if m, err := unmarshalInterfaceMapJSON(`{"k":"v"}`); err != nil || m["k"] != "v" {
			t.Fatalf("valid: got %v %v", m, err)
		}
		_, err := unmarshalInterfaceMapJSON("not-json")
		var ue *metadataJSONUnmarshalError
		if !errors.As(err, &ue) {
			t.Fatalf("invalid: error = %T %v", err, err)
		}
	})
}
