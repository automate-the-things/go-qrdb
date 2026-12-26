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

package wire

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestOnBehalf_RoundTrips(t *testing.T) {
	for name, o := range map[string]OnBehalf{
		"a request":  {Method: "kv.Put", Assertion: "YXNzZXJ0aW9u", Signature: "c2ln", Payload: []byte{0x0a, 0x01, 'k'}},
		"no payload": {Method: "admin.Health", Assertion: "a", Signature: "s", Payload: []byte{}},
	} {
		b, err := EncodeOnBehalf(o)
		if err != nil {
			t.Fatalf("%s: encode: %v", name, err)
		}
		got, err := DecodeOnBehalf(b)
		if err != nil || !reflect.DeepEqual(got, o) {
			t.Fatalf("%s: round trip = %+v, %v; want %+v", name, got, err, o)
		}
	}
}

func TestOnBehalf_RefusesMalformedEnvelopes(t *testing.T) {
	good, err := EncodeOnBehalf(OnBehalf{Method: "kv.Put", Assertion: "a", Signature: "s"})
	if err != nil {
		t.Fatal(err)
	}
	emptyMethod, _ := EncodeOnBehalf(OnBehalf{Assertion: "a", Signature: "s"})
	for name, b := range map[string][]byte{
		"empty":               nil,
		"truncated length":    good[:1],
		"truncated method":    good[:4],
		"truncated assertion": good[:2+6+1],
		"truncated signature": good[:len(good)-1],
		"no method":           emptyMethod,
	} {
		var fe *OnBehalfFieldError
		if _, err := DecodeOnBehalf(b); !errors.As(err, &fe) || fe.Error() == "" {
			t.Errorf("%s: DecodeOnBehalf = %v; want *OnBehalfFieldError", name, err)
		}
	}
	var tooLong *MethodTooLongError
	if _, err := EncodeOnBehalf(OnBehalf{Method: strings.Repeat("m", MaxMethodLen+1)}); !errors.As(err, &tooLong) {
		t.Errorf("an over-long method encoded: %v", err)
	}
	var fe *OnBehalfFieldError
	if _, err := EncodeOnBehalf(OnBehalf{Method: "m", Assertion: strings.Repeat("a", 1<<16)}); !errors.As(err, &fe) {
		t.Errorf("an over-long assertion encoded: %v", err)
	}
}
