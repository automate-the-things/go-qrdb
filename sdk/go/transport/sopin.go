// Copyright 2026 Jeremy Hahn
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

package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"sync"
	"unicode/utf16"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/pinhook"
)

// SOPINHeader is the HTTP header the REST and MCP transports send the SO PIN
// in. It is the server's middleware.SOPINHeader.
const SOPINHeader = "X-QRDB-SO-PIN"

// SOPINMetadataKey is the gRPC metadata key the gRPC and Unix socket
// transports send the SO PIN in. It is the server's
// middleware.SOPINMetadataKey.
const SOPINMetadataKey = "x-qrdb-so-pin"

// Secret is a PIN a request carries as bytes that can be wiped. Its JSON
// form is a plain JSON string, byte-identical to the string field it
// replaces, so the wire format does not change. A barrier or ceremony
// request's SOPin/UserPin is consumed: every transport zeroes it when the
// call returns, whatever the outcome (see BarrierInitializeRequest).
//
// Every other rendering redacts: String, GoString, every fmt verb (Format),
// slog (LogValue) and MarshalText all produce redacted and never the bytes,
// so a Secret that reaches a log line, an error string or a %v of the request
// struct that holds it leaks nothing.
//
// MarshalJSON and UnmarshalJSON are deliberately NOT redacted: the JSON body
// is the only carrier a REST or MCP request has for the PIN, so the JSON form
// is the wire encoding, and redacting it would send every server
// "[REDACTED]" instead of the PIN. Never json.Marshal a Secret into a log.
type Secret []byte

// redacted ("[REDACTED]") is what every non-wire rendering of a Secret produces.
const redacted = "[REDACTED]"

// String returns redacted, never the secret's bytes.
func (s Secret) String() string { return redacted }

// GoString returns redacted for %#v, never the secret's bytes.
func (s Secret) GoString() string { return redacted }

// Format writes redacted for every verb, flag and width, so %x, %d, %q
// and the rest cannot print the bytes the way they would for a []byte.
func (s Secret) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, redacted) }

// LogValue makes slog log redacted in place of the secret.
func (s Secret) LogValue() slog.Value { return slog.StringValue(redacted) }

// MarshalText returns redacted: a text encoding is never the wire form.
func (s Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }

// MarshalJSON encodes the secret as a JSON string. This is the REST/MCP wire
// encoding of the PIN and is therefore not redacted (see Secret).
func (s Secret) MarshalJSON() ([]byte, error) {
	return json.Marshal(string(s))
}

// UnmarshalJSON decodes a JSON string (or null) into the secret. It decodes
// straight into a new byte slice, with no Go string copy, and wipes the
// bytes the secret held before: an object that repeats a PIN field decodes
// it once per occurrence, and only the last buffer reaches the caller's
// wipe. A refused input leaves the held value as it was.
func (s *Secret) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		s.Wipe()
		*s = nil
		return nil
	}
	if len(data) < 2 || data[0] != '"' || data[len(data)-1] != '"' {
		return &json.UnmarshalTypeError{Value: "non-string", Type: reflect.TypeOf(Secret(nil))}
	}
	out, err := unquoteSecret(data[1 : len(data)-1])
	if err != nil {
		return err
	}
	s.Wipe()
	*s = out
	return nil
}

// SecretSyntaxError reports a JSON string a Secret could not decode. It
// never carries the input: the input is the secret.
type SecretSyntaxError struct{}

func (e *SecretSyntaxError) Error() string {
	return "transport: secret is not a valid JSON string"
}

// unquoteSecret decodes the body of a JSON string straight into a new byte
// slice, so no Go string copy of the secret exists. It follows
// encoding/json's string decoding: invalid UTF-8 and unpaired surrogates
// become U+FFFD. On error the partial output is wiped.
func unquoteSecret(body []byte) (Secret, error) {
	out := make([]byte, 0, len(body))
	fail := func() (Secret, error) {
		clear(out[:cap(out)])
		return nil, &SecretSyntaxError{}
	}
	for i := 0; i < len(body); {
		c := body[i]
		switch {
		case c == '\\':
			if i+1 >= len(body) {
				return fail()
			}
			switch e := body[i+1]; e {
			case '"', '\\', '/':
				out = appendWiping(out, e)
			case 'b':
				out = appendWiping(out, '\b')
			case 'f':
				out = appendWiping(out, '\f')
			case 'n':
				out = appendWiping(out, '\n')
			case 'r':
				out = appendWiping(out, '\r')
			case 't':
				out = appendWiping(out, '\t')
			case 'u':
				r := hex4(body[i+2:])
				if r < 0 {
					return fail()
				}
				i += 6
				if utf16.IsSurrogate(r) {
					r2 := rune(-1)
					if i+1 < len(body) && body[i] == '\\' && body[i+1] == 'u' {
						r2 = hex4(body[i+2:])
					}
					if dec := utf16.DecodeRune(r, r2); dec != utf8.RuneError {
						r = dec
						i += 6
					} else {
						r = utf8.RuneError
					}
				}
				out = appendRuneWiping(out, r)
				continue
			default:
				return fail()
			}
			i += 2
		case c == '"' || c < 0x20:
			return fail()
		case c < utf8.RuneSelf:
			out = appendWiping(out, c)
			i++
		default:
			r, size := utf8.DecodeRune(body[i:])
			if r == utf8.RuneError && size == 1 {
				out = appendRuneWiping(out, utf8.RuneError)
			} else {
				out = appendWiping(out, body[i:i+size]...)
			}
			i += size
		}
	}
	return out, nil
}

// hex4 reads the four hex digits of a \u escape, or returns -1.
func hex4(b []byte) rune {
	if len(b) < 4 {
		return -1
	}
	var r rune
	for _, c := range b[:4] {
		switch {
		case '0' <= c && c <= '9':
			c -= '0'
		case 'a' <= c && c <= 'f':
			c = c - 'a' + 10
		case 'A' <= c && c <= 'F':
			c = c - 'A' + 10
		default:
			return -1
		}
		r = r*16 + rune(c)
	}
	return r
}

// appendWiping appends b to dst; when dst must grow, the old backing array
// is wiped after the copy, so no stale copy of the secret is left behind.
func appendWiping(dst []byte, b ...byte) []byte {
	if len(dst)+len(b) > cap(dst) {
		grown := make([]byte, len(dst), 2*cap(dst)+len(b))
		copy(grown, dst)
		clear(dst[:cap(dst)])
		dst = grown
	}
	return append(dst, b...)
}

// appendRuneWiping appends the UTF-8 encoding of r to dst and wipes the
// scratch it encoded into.
func appendRuneWiping(dst []byte, r rune) []byte {
	var buf [utf8.UTFMax]byte
	n := utf8.EncodeRune(buf[:], r)
	dst = appendWiping(dst, buf[:n]...)
	clear(buf[:])
	return dst
}

// Wipe zeroes the secret's bytes in place.
func (s Secret) Wipe() { clear(s) }

// soPINKey is the context key WithSOPIN binds under.
type soPINKey struct{}

// soPIN holds the SDK's own copy of an SO PIN for the calls made with one
// context, sealed in protected memory. The release function WithSOPIN returns
// destroys it, and it is never logged: it has no String method and its field
// is unexported. mu orders release against a transport opening the PIN, so a
// call racing release either reads the whole PIN or sees none bound.
type soPIN struct {
	mu  sync.RWMutex
	pin *secure.Secret
}

// WithSOPIN returns a context that presents pin as the SO dual-factor PIN on
// every call made with it, on every transport:
//
//   - REST and MCP send it in the X-QRDB-SO-PIN header;
//   - gRPC and the Unix socket send it in the x-qrdb-so-pin metadata entry;
//   - QUIC, whose frames have no headers, sends it only in the request
//     message's so_pin field;
//   - the embedded transport runs in process with no SO gate and ignores it.
//
// Every network transport also fills the so_pin field of the operations whose
// request has one -- BarrierSeal, BarrierInitializeShamir, BarrierRekey,
// BarrierGenerateRecoveryKeys, CeremonyInitialize and CeremonySignCSR -- from
// the bound PIN when the request carries none, because the server reads that
// field too. A caller therefore never sets SOPin by hand on any transport. A
// request that already carries a different SOPin is refused with
// *SOPINConflictError rather than sending either.
//
// The server reads it only on the operations its SO gate covers, and only
// over TLS. WithSOPIN seals a copy of pin into protected memory, so the
// caller may wipe its own buffer at once; release destroys the SDK's copy and
// must be called when the calls are done (defer it). After release the
// context presents no PIN. An empty pin binds nothing. The error is the
// protected-memory failure that kept the PIN from being sealed, in which case
// ctx is returned unchanged and release is a no-op. Scope the context to the
// SO operation: a PIN bound to a long-lived context rides every request made
// with it.
func WithSOPIN(ctx context.Context, pin []byte) (context.Context, func(), error) {
	if len(pin) == 0 {
		return context.WithValue(ctx, soPINKey{}, &soPIN{}), func() {}, nil
	}
	// NewSecret consumes its argument, so it is handed a copy: the caller's
	// buffer stays the caller's.
	sealed, err := secure.NewSecret(ctx, append([]byte(nil), pin...))
	if err != nil {
		return ctx, func() {}, err
	}
	held := &soPIN{pin: sealed}
	release := func() {
		held.mu.Lock()
		held.pin.Destroy()
		held.pin = nil
		held.mu.Unlock()
	}
	return context.WithValue(ctx, soPINKey{}, held), release, nil
}

// SOPINFromContext returns a plaintext copy of the SO PIN bound by WithSOPIN,
// and whether one is bound and not yet released. Transports call it at the
// last moment and wipe the copy once it has been written to the wire. The
// error is a protected-memory failure opening the sealed PIN; a transport
// refuses the call on it rather than sending the call without its PIN.
func SOPINFromContext(ctx context.Context) ([]byte, bool, error) {
	held, ok := ctx.Value(soPINKey{}).(*soPIN)
	if !ok {
		return nil, false, nil
	}
	held.mu.RLock()
	defer held.mu.RUnlock()
	if held.pin == nil {
		return nil, false, nil
	}
	buf, err := held.pin.Open(ctx)
	if err != nil {
		return nil, false, err
	}
	defer buf.Destroy()
	pin, err := secure.CopyOut(buf)
	if err != nil {
		return nil, false, err
	}
	return pin, true, nil
}

// SOPINConflictError is returned by every network transport when a request's
// own SOPin field and the PIN bound by WithSOPIN are both set and differ. The
// field carries one PIN, so the transport cannot send both, and choosing one
// silently would verify a PIN the caller did not mean.
type SOPINConflictError struct {
	// Method is the transport method refused.
	Method string
}

// Error returns a description that names the method and never the PIN.
func (e *SOPINConflictError) Error() string {
	return "transport: " + e.Method + ": request SOPin differs from the SO PIN bound by WithSOPIN"
}

// ResolveSOPIN returns the SO PIN a request carries in its so_pin field, on
// every network transport: the request's own SOPin, or the PIN bound by
// WithSOPIN when the request has none. Both set and different is a
// *SOPINConflictError. The bound PIN is returned as a fresh copy; a request
// PIN is returned as is. Every call site defers Wipe on the result once the
// error is checked (wiping an aliased request PIN twice is harmless).
func ResolveSOPIN(ctx context.Context, method string, requestPIN Secret) (Secret, error) {
	bound, ok, err := SOPINFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if !ok {
		return requestPIN, nil
	}
	defer secure.Wipe(bound)
	if len(requestPIN) != 0 && !bytes.Equal(requestPIN, bound) {
		return nil, &SOPINConflictError{Method: method}
	}
	resolved := append(Secret(nil), bound...)
	pinhook.Record(ctx, resolved)
	return resolved, nil
}

// SOPINUnaryClientInterceptor sends the PIN bound by WithSOPIN in the
// x-qrdb-so-pin metadata entry of every unary RPC made with that context --
// when secure reports that the connection uses TLS transport credentials.
// Over a plaintext connection a PIN-bound RPC is refused with
// *SOPINRequiresTLSError before it is sent; an RPC with no bound PIN passes
// either way. Shared by the gRPC and Unix SDK transports, which name
// themselves in transportName. gRPC metadata values are strings, which Go
// cannot wipe; the SDK's byte copy is wiped as soon as the string is built.
func SOPINUnaryClientInterceptor(transportName string, secure bool) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx, err := withSOPINMetadata(ctx, transportName, secure)
		if err != nil {
			return err
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// SOPINStreamClientInterceptor is SOPINUnaryClientInterceptor for streaming
// RPCs.
func SOPINStreamClientInterceptor(transportName string, secure bool) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		ctx, err := withSOPINMetadata(ctx, transportName, secure)
		if err != nil {
			return nil, err
		}
		return streamer(ctx, desc, cc, method, opts...)
	}
}

func withSOPINMetadata(ctx context.Context, transportName string, tlsConn bool) (context.Context, error) {
	pin, ok, err := SOPINFromContext(ctx)
	if err != nil {
		return ctx, err
	}
	if !ok {
		return ctx, nil
	}
	defer secure.Wipe(pin)
	if !tlsConn {
		return ctx, &SOPINRequiresTLSError{Transport: transportName}
	}
	return metadata.AppendToOutgoingContext(ctx, SOPINMetadataKey, string(pin)), nil
}

// ConfiguredHost returns the host[:port] of a transport's configured address,
// the only host SOPINRoundTripper sends the SO PIN to. An address that does
// not parse yields "", which matches no request, so a bound PIN is refused
// rather than sent.
func ConfiguredHost(address string) string {
	u, err := url.Parse(address)
	if err != nil {
		return ""
	}
	return u.Host
}

// SOPINRoundTripper wraps base so that a request made with a context bound by
// WithSOPIN carries the PIN in the X-QRDB-SO-PIN header -- but only on a hop
// that is https AND addressed to configuredHost, the host the transport was
// configured with. The REST and MCP transports install it, naming themselves
// in transportName for the errors.
//
// Every hop is checked, because an http.Client calls RoundTrip again for each
// redirect it follows: a PIN-bound request whose hop is plaintext is refused
// with *SOPINRequiresTLSError, and one whose hop names another host with
// *SOPINForeignHostError, before anything is sent. A request whose context
// GuardBarrierSecret marked, because its body carries a barrier secret, is
// refused on a plaintext hop the same way, with the error
// RequireTLSForBarrierSecret returns, and on a redirect to a host other than
// the one it was first sent to with *BarrierSecretForeignHostError. A request without a bound PIN or a
// marked secret passes through untouched.
func SOPINRoundTripper(base http.RoundTripper, transportName, configuredHost string) http.RoundTripper {
	return &soPINRoundTripper{base: base, transport: transportName, host: configuredHost}
}

type soPINRoundTripper struct {
	base      http.RoundTripper
	transport string
	host      string
}

// RoundTrip implements http.RoundTripper.
func (rt *soPINRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if kind, marked := barrierSecretInContext(req.Context()); marked {
		if err := barrierSecretHopError(rt.transport, kind, req); err != nil {
			return nil, err
		}
	}
	pin, ok, err := SOPINFromContext(req.Context())
	if err != nil {
		return nil, err
	}
	if !ok {
		return rt.base.RoundTrip(req)
	}
	if req.URL.Scheme != "https" {
		secure.Wipe(pin)
		return nil, &SOPINRequiresTLSError{Transport: rt.transport}
	}
	if req.URL.Host != rt.host {
		secure.Wipe(pin)
		return nil, &SOPINForeignHostError{Transport: rt.transport, Host: req.URL.Host}
	}
	if req.Response != nil {
		secure.Wipe(pin)
		return nil, &SOPINRedirectError{Transport: rt.transport, Status: req.Response.StatusCode}
	}
	// Clone before mutating headers, per the RoundTripper contract.
	clone := req.Clone(req.Context())
	clone.Header.Set(SOPINHeader, string(pin))
	secure.Wipe(pin)
	return rt.base.RoundTrip(clone)
}

// SOPINRequiresTLSError is returned when a call made with a context bound by
// WithSOPIN would travel over a connection that is not TLS: a plaintext gRPC
// or Unix socket connection, or an http:// hop on REST or MCP -- including a
// redirect to one. The request is refused before it is sent, so the PIN never
// crosses a plaintext connection.
type SOPINRequiresTLSError struct {
	// Transport names the SDK transport that refused ("rest", "grpc", ...).
	Transport string
}

// Error returns a description that never contains the PIN.
func (e *SOPINRequiresTLSError) Error() string {
	return "transport: " + e.Transport + ": the SO PIN is sent only over TLS; this connection is not TLS"
}

// SOPINForeignHostError is returned when a REST or MCP call made with a
// context bound by WithSOPIN is redirected to a host other than the one the
// transport was configured with. The redirected request is refused before it
// is sent, so the PIN never reaches a host the caller did not name.
type SOPINForeignHostError struct {
	// Transport names the SDK transport that refused.
	Transport string
	// Host is the host the redirect named.
	Host string
}

// Error returns a description that never contains the PIN.
func (e *SOPINForeignHostError) Error() string {
	return "transport: " + e.Transport + ": refusing to send the SO PIN to " + e.Host + ", which is not the configured host"
}

// SOPINRedirectError is returned when a REST or MCP request whose context is
// bound by WithSOPIN, or whose body carries an SO PIN, is answered with a
// redirect, to the configured host included. The redirected request is
// refused before it is sent, so the PIN is never replayed to a path the server
// names.
type SOPINRedirectError struct {
	// Transport names the SDK transport that refused ("rest", "mcp").
	Transport string
	// Status is the HTTP status of the redirect response (307, 308, ...).
	Status int
}

// Error returns a description that never contains the PIN.
func (e *SOPINRedirectError) Error() string {
	return "transport: " + e.Transport + ": the SO PIN is never resent on a redirect; refusing to follow a " +
		strconv.Itoa(e.Status) + " " + http.StatusText(e.Status)
}
