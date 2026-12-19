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
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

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
type Secret []byte

// secretRedacted is all a Secret prints: fmt never shows a PIN's text, its
// bytes or its length, whatever the verb (go-qrdb#1809).
const secretRedacted = "transport.Secret(redacted)"

// String returns the redaction marker, never the PIN.
func (s Secret) String() string { return secretRedacted }

// GoString returns the redaction marker for %#v, never the PIN.
func (s Secret) GoString() string { return secretRedacted }

// Format writes the redaction marker for every verb, ignoring flags, width
// and precision, so %s, %q, %x, %d and the rest never print the PIN or its
// length. A nil and an empty Secret print the same marker. %T and %p are
// fmt's own output, which no method replaces: the type name and the address
// of the backing array, never the bytes. fmt calls no method of an
// unexported struct field, so a type that holds a Secret in an unexported
// field prints its raw bytes unless it has its own redacting Format or
// String; every such type defines one.
func (s Secret) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, secretRedacted)
}

// MarshalJSON encodes the secret as a JSON string.
func (s Secret) MarshalJSON() ([]byte, error) {
	return json.Marshal(string(s))
}

// UnmarshalJSON decodes a JSON string into the secret. The string is
// unescaped straight into a buffer the Secret owns, so no Go string (which
// could never be wiped) ever holds the PIN. A previous value is wiped before
// it is replaced, so an object that repeats a PIN member leaves no copy of
// the earlier one behind. null leaves the secret unchanged, as encoding/json
// does for a string. The decoding matches encoding/json's for a string:
// escapes, surrogate pairs, and U+FFFD for invalid UTF-8 or a lone
// surrogate.
func (s *Secret) UnmarshalJSON(data []byte) error {
	if bytes.Equal(data, []byte("null")) {
		return nil
	}
	if len(data) < 2 || data[0] != '"' || data[len(data)-1] != '"' {
		return &json.UnmarshalTypeError{Value: jsonKind(data), Type: reflect.TypeFor[Secret]()}
	}
	decoded, ok := unquoteJSONBytes(data[1 : len(data)-1])
	if !ok {
		return &json.UnmarshalTypeError{Value: "string", Type: reflect.TypeFor[Secret]()}
	}
	clear(*s)
	*s = decoded
	return nil
}

// jsonKind names the JSON value kind data starts with, for a type error that
// never quotes the value itself.
func jsonKind(data []byte) string {
	if len(data) == 0 {
		return "value"
	}
	switch data[0] {
	case '{':
		return "object"
	case '[':
		return "array"
	case 't', 'f':
		return "bool"
	default:
		return "number"
	}
}

// unquoteJSONBytes unescapes the body of a JSON string (the bytes between
// its quotes) into a fresh buffer sized for the worst case up front, so the
// plaintext is never copied by a growing append. On failure the partial
// buffer is wiped and ok is false.
func unquoteJSONBytes(in []byte) (out Secret, ok bool) {
	// Each input byte yields at most three output bytes (an invalid byte
	// becomes the three-byte U+FFFD).
	out = make(Secret, 0, 3*len(in))
	defer func() {
		if !ok {
			clear(out[:cap(out)])
			out = nil
		}
	}()
	for i := 0; i < len(in); {
		c := in[i]
		switch {
		case c == '\\':
			if i+1 >= len(in) {
				return out, false
			}
			switch in[i+1] {
			case '"', '\\', '/':
				out = append(out, in[i+1])
			case 'b':
				out = append(out, '\b')
			case 'f':
				out = append(out, '\f')
			case 'n':
				out = append(out, '\n')
			case 'r':
				out = append(out, '\r')
			case 't':
				out = append(out, '\t')
			case 'u':
				r, n := unquoteJSONRune(in[i:])
				if n == 0 {
					return out, false
				}
				out = utf8.AppendRune(out, r)
				i += n
				continue
			default:
				return out, false
			}
			i += 2
		case c < 0x20:
			return out, false
		case c < utf8.RuneSelf:
			out = append(out, c)
			i++
		default:
			r, size := utf8.DecodeRune(in[i:])
			if r == utf8.RuneError && size == 1 {
				out = utf8.AppendRune(out, utf8.RuneError)
			} else {
				out = append(out, in[i:i+size]...)
			}
			i += size
		}
	}
	return out, true
}

// unquoteJSONRune decodes the \uXXXX escape at the start of in, joining a
// surrogate pair the way encoding/json does: a lone or mismatched surrogate
// is U+FFFD. It returns the rune and the bytes consumed, 0 when the escape is
// malformed.
func unquoteJSONRune(in []byte) (rune, int) {
	r := hex4(in)
	if r < 0 {
		return 0, 0
	}
	if !utf16.IsSurrogate(r) {
		return r, 6
	}
	if len(in) >= 12 && in[6] == '\\' && in[7] == 'u' {
		if r2 := hex4(in[6:]); r2 >= 0 {
			if dec := utf16.DecodeRune(r, r2); dec != unicode.ReplacementChar {
				return dec, 12
			}
		}
	}
	return unicode.ReplacementChar, 6
}

// hex4 reads the four hex digits of the \uXXXX escape at the start of in,
// or returns -1.
func hex4(in []byte) rune {
	if len(in) < 6 || in[0] != '\\' || in[1] != 'u' {
		return -1
	}
	var r rune
	for _, c := range in[2:6] {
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

// ConsumedPINError is returned by every transport, before anything is sent,
// when a request's SO or user PIN is non-empty and all zero bytes. Every
// transport consumes a request's PINs: it wipes them in place when the call
// returns, keeping their length. A request object sent a second time
// therefore carries zero bytes where its PIN was, and sending them would
// spend one of the SO lockout attempts on a PIN the caller never meant. Set
// the PIN again (or build a new request) before resending.
type ConsumedPINError struct {
	// Method is the transport method refused.
	Method string
	// Field names the consumed PIN: "SO PIN" or "user PIN".
	Field string
}

// Error returns a description that names the method and the field, never the
// PIN.
func (e *ConsumedPINError) Error() string {
	return "transport: " + e.Method + ": the request's " + e.Field +
		" was consumed (wiped) by an earlier call; set it again before resending"
}

// consumed reports whether s is a PIN a transport has already wiped:
// non-empty and every byte zero. An empty PIN is not consumed; it is absent.
func (s Secret) consumed() bool {
	if len(s) == 0 {
		return false
	}
	for _, b := range s {
		if b != 0 {
			return false
		}
	}
	return true
}

// consumedPINCarrier is implemented by every request type that carries a
// consumable PIN. consumedPIN returns the name of the first consumed PIN
// field ("SO PIN", "user PIN"), or "" when none is. A nil request has none.
type consumedPINCarrier interface {
	consumedPIN() string
}

// RefuseConsumedPINs returns a *ConsumedPINError when req carries a PIN that
// an earlier call consumed (see ConsumedPINError), and nil otherwise --
// including for a request with no PIN fields. req is any payload a generic
// Request accepts: an SDK request type, MCP tool arguments
// (map[string]any: so_pin, user_pin and their _b64 forms, keys matched
// case-insensitively like the server's encoding/json decoder) or a protobuf
// request message (its so_pin and user_pin fields). Every transport calls it first
// on each PIN-carrying call, before resolving the SO PIN and before any I/O,
// so a resent request never reaches the server. The deferred WipePINs still
// runs on the refusal.
func RefuseConsumedPINs(method string, req any) error {
	var field string
	switch r := req.(type) {
	case consumedPINCarrier:
		field = r.consumedPIN()
	case map[string]any:
		field = consumedMapPIN(r)
	case proto.Message:
		field = consumedProtoPIN(r)
	default:
		field = consumedValuePIN(req)
	}
	if field != "" {
		return &ConsumedPINError{Method: method, Field: field}
	}
	return nil
}

// RefuseConsumedPINsJSON returns *ConsumedPINError when data, the JSON
// encoding of a request a transport is about to send, is an object whose
// so_pin or user_pin (plain text, or base64 under the _b64 key) is a
// consumed PIN. The keys match case-insensitively, as the server's
// encoding/json decoder matches them to its tagged request structs, so
// {"SO_PIN": ...} is refused like {"so_pin": ...}. It checks the bytes that
// go on the wire, so every Go value
// that encodes to such an object is covered whatever its type: a typed map,
// json.RawMessage, a struct with json tags or a pointer to one.
//
// It reads every top-level member in wire order and never collapses
// duplicate keys, so a later occurrence of a PIN key cannot hide an earlier
// consumed one: the server's encoding/json decoder leaves a Secret field
// unchanged for a trailing null, so {"so_pin":"\u0000\u0000","so_pin":null}
// would still verify the consumed PIN there. Any consumed occurrence refuses;
// a null or non-string value is skipped. A body that is not a JSON object is
// not refused, nor is one that fails to decode before a consumed PIN is seen
// (the server rejects malformed JSON without verifying a PIN).
func RefuseConsumedPINsJSON(method string, data []byte) error {
	if field := consumedJSONPIN(data); field != "" {
		return &ConsumedPINError{Method: method, Field: field}
	}
	return nil
}

// consumedJSONPIN scans the members of the JSON object data in order and
// returns the label of the first pinArgs entry (SO PIN before user PIN) with
// a consumed occurrence, or "" when there is none. It stops at a decode
// error, keeping what it has seen.
func consumedJSONPIN(data []byte) string {
	dec := json.NewDecoder(bytes.NewReader(data))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return ""
	}
	seen := make(map[string]bool, len(pinArgs))
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			break
		}
		key, ok := tok.(string)
		if !ok {
			break
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			break
		}
		if len(raw) == 0 || raw[0] != '"' {
			continue
		}
		for _, p := range pinArgs {
			isPlain := strings.EqualFold(key, p.name)
			isB64 := strings.EqualFold(key, p.name+"_b64")
			if !isPlain && !isB64 {
				continue
			}
			var s string
			if json.Unmarshal(raw, &s) == nil && consumedText(s, isB64) {
				seen[p.label] = true
			}
		}
	}
	for _, p := range pinArgs {
		if seen[p.label] {
			return p.label
		}
	}
	return ""
}

// consumedValuePIN checks a request passed by value: REST marshals any value,
// so a *req resent after its PIN was wiped must be refused like the pointer.
// The copy shares the value's PIN slices, so it reads the very bytes sent.
func consumedValuePIN(req any) string {
	v := reflect.ValueOf(req)
	if !v.IsValid() || v.Kind() != reflect.Struct {
		return ""
	}
	p := reflect.New(v.Type())
	p.Elem().Set(v)
	if c, ok := p.Interface().(consumedPINCarrier); ok {
		return c.consumedPIN()
	}
	return ""
}

// pinArgs names the PIN arguments a server reads from a generic payload --
// MCP tool arguments and protobuf request fields -- with the label a
// ConsumedPINError reports for each.
var pinArgs = []struct{ name, label string }{
	{"so_pin", consumedSOPIN},
	{"user_pin", consumedUserPIN},
}

// consumedMapPIN reports the first consumed PIN in MCP tool arguments or a
// decoded JSON body: the plain so_pin/user_pin argument (a string, []byte or
// Secret) and its base64 form so_pin_b64/user_pin_b64, which the server
// decodes. Keys match case-insensitively (strings.EqualFold, the Unicode
// simple folding encoding/json uses when the REST server decodes a body into
// its tagged request structs), so SO_PIN, So_Pin or ſo_pin is checked too.
// With several keys that fold to one name the server keeps the last one, an
// order the decoded map has lost, so any consumed value among them refuses.
// The outer loop over pinArgs keeps the reported label deterministic.
func consumedMapPIN(args map[string]any) string {
	for _, p := range pinArgs {
		b64 := p.name + "_b64"
		for k, v := range args {
			if (strings.EqualFold(k, p.name) && consumedArg(v, false)) ||
				(strings.EqualFold(k, b64) && consumedArg(v, true)) {
				return p.label
			}
		}
	}
	return ""
}

func consumedArg(v any, b64 bool) bool {
	switch x := v.(type) {
	case []byte:
		// encoding/json sends a []byte as the base64 of its bytes, so under
		// a _b64 key the server decodes exactly these bytes, and under a
		// text key an all-zero buffer is a wiped PIN either way.
		return Secret(x).consumed()
	case string:
		return consumedText(x, b64)
	case Secret:
		// Secret marshals as the JSON string of its bytes, like a string.
		return consumedText(string(x), b64)
	default:
		return false
	}
}

// consumedText reports whether the JSON string s carries a consumed PIN: s
// itself under a text key, the bytes it base64-decodes to under a _b64 key.
func consumedText(s string, b64 bool) bool {
	if !b64 {
		return Secret(s).consumed()
	}
	decoded, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return false
	}
	return Secret(decoded).consumed()
}

// consumedProtoPIN reports the first consumed PIN in a protobuf request,
// read through protoreflect by field name, so every generated request
// message with an so_pin or user_pin field is covered without a per-type
// getter list.
func consumedProtoPIN(m proto.Message) string {
	msg := m.ProtoReflect()
	if !msg.IsValid() {
		return ""
	}
	fields := msg.Descriptor().Fields()
	for _, p := range pinArgs {
		fd := fields.ByName(protoreflect.Name(p.name))
		if fd == nil || fd.IsList() || fd.IsMap() || !msg.Has(fd) {
			continue
		}
		var s Secret
		switch fd.Kind() {
		case protoreflect.StringKind:
			s = Secret(msg.Get(fd).String())
		case protoreflect.BytesKind:
			s = Secret(msg.Get(fd).Bytes())
		default:
			continue
		}
		if s.consumed() {
			return p.label
		}
	}
	return ""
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
