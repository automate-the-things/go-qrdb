// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package quic

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// refusingFrames answers every frame with a throttled refusal that names a
// delay, a reason and its metadata, and records the method it refused last.
type refusingFrames struct {
	body []byte
	last string
}

func newRefusingFrames(t *testing.T) *refusingFrames {
	t.Helper()
	body, err := wire.EncodeErrorPayload(wire.StatusResourceExhausted, wire.ErrorPayload{
		Message:       "busy",
		RetryAfter:    2 * time.Second,
		HasRetryAfter: true,
		Info:          &wire.ErrorInfo{Domain: transport.RefusalDomain, Reason: "BUSY", Metadata: map[string]string{"limit": "1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &refusingFrames{body: body}
}

func (f *refusingFrames) send(_ context.Context, method, _ string, _ []byte) (uint16, []byte, error) {
	f.last = method
	return wire.StatusResourceExhausted, f.body, nil
}

// assertRefusalKept fails unless the first RequestError in err's chain is the
// refusal refusingFrames answered, with every field a caller acts on.
func assertRefusalKept(t *testing.T, err error) {
	t.Helper()
	var re *transport.RequestError
	if !errors.As(err, &re) {
		t.Fatalf("error = %T %v, want *transport.RequestError", err, err)
	}
	if re.StatusCode == 0 || re.RetryAfter != 2*time.Second || re.Reason != "BUSY" || re.Metadata["limit"] != "1" {
		t.Errorf("error = %+v, want the server's status, delay, reason and metadata", re)
	}
}

// TestTenantCall_RefusalKept pins that a refused tenant call reports the
// server's refusal and not a wrapper that hides its fields.
func TestTenantCall_RefusalKept(t *testing.T) {
	tr := NewFrameTransport("", newRefusingFrames(t).send)
	ctx := context.Background()
	for name, call := range map[string]func() error{
		"GetTenant": func() error { _, err := tr.GetTenant(ctx, "acme"); return err },
		"ListTenants": func() error {
			_, err := tr.ListTenants(ctx, &transport.ListTenantsRequest{})
			return err
		},
		"DeleteTenant": func() error { return tr.DeleteTenant(ctx, "acme") },
	} {
		t.Run(name, func(t *testing.T) { assertRefusalKept(t, call()) })
	}
}

// TestEveryCall_RefusalKept calls every method of the transport and holds each
// one to the same rule. The few a frame transport refuses before the wire are
// named with the refusal each gives, so a method that stops reaching the
// server fails here.
func TestEveryCall_RefusalKept(t *testing.T) {
	ctx := context.Background()
	ctxType := reflect.TypeFor[context.Context]()
	errType := reflect.TypeFor[error]()

	noStream := func(err error) bool { return errors.Is(err, errFrameStream) }
	embedded := func(err error) bool { return errors.Is(err, transport.ErrEmbeddedOnly) }
	unserved := func(err error) bool {
		var e *transport.NotImplementedError
		return errors.As(err, &e)
	}
	refusedLocally := map[string]func(error) bool{
		"Watch":                      noStream,
		"WatchPrefix":                noStream,
		"SealStoreDelete":            embedded,
		"SealStoreGet":               embedded,
		"SealStoreList":              embedded,
		"SealStorePut":               embedded,
		"SealStoreReseal":            embedded,
		"SealStoreStatus":            embedded,
		"TenantProtectionReport":     embedded,
		"VolumePoolProtectionReport": embedded,
		"EmitAudit":                  unserved,
		"Request":                    unserved,
	}
	policy := &transport.SetTenantPlacementPolicyRequest{TenantID: "acme", Policy: []byte(`{"tenant":"acme"}`)}

	reached := 0
	typ := reflect.TypeFor[*Transport]()
	for i := range typ.NumMethod() {
		m := typ.Method(i)
		sig := m.Type
		if sig.NumIn() < 2 || sig.In(1) != ctxType || sig.NumOut() == 0 || sig.Out(sig.NumOut()-1) != errType || m.Name == "Connect" {
			continue
		}
		t.Run(m.Name, func(t *testing.T) {
			frames := newRefusingFrames(t)
			args := []reflect.Value{reflect.ValueOf(NewFrameTransport("", frames.send)), reflect.ValueOf(ctx)}
			for n := 2; n < sig.NumIn() && (n < sig.NumIn()-1 || !sig.IsVariadic()); n++ {
				switch in := sig.In(n); {
				case in == reflect.TypeOf(policy):
					args = append(args, reflect.ValueOf(policy))
				case in.Kind() == reflect.Pointer:
					req := reflect.New(in.Elem())
					if in.Elem().Kind() == reflect.Struct {
						if db := req.Elem().FieldByName("Database"); db.Kind() == reflect.String {
							db.SetString("acme")
						}
					}
					args = append(args, req)
				case in.Kind() == reflect.String:
					args = append(args, reflect.ValueOf("acme").Convert(in))
				default:
					args = append(args, reflect.Zero(in))
				}
			}
			out := m.Func.Call(args)
			err, _ := out[len(out)-1].Interface().(error)
			if refused, ok := refusedLocally[m.Name]; ok {
				if frames.last != "" || !refused(err) {
					t.Errorf("error = %v after frame %q, want the method's own refusal and no frame", err, frames.last)
				}
				return
			}
			if frames.last == "" {
				t.Fatalf("the call reached no server: %v", err)
			}
			reached++
			assertRefusalKept(t, err)
		})
	}
	if reached == 0 {
		t.Fatal("no method reached the server")
	}
}
