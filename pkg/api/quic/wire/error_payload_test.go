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
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
)

// TestErrorPayload_RoundTrips: the message and the delay survive the frame,
// a delay of zero is still a delay, and no delay stays none.
func TestErrorPayload_RoundTrips(t *testing.T) {
	for name, p := range map[string]ErrorPayload{
		"message only":      {Message: "key not found"},
		"with a delay":      {Message: "SO PIN locked", RetryAfter: 1500 * time.Millisecond, HasRetryAfter: true},
		"retry now":         {Message: "throttled", HasRetryAfter: true},
		"no message at all": {},
		"with a reason":     {Message: "not a replica", Info: &ErrorInfo{Domain: "qrdb.v1", Reason: "NOT_A_REPLICA", Metadata: map[string]string{"replicas": "1"}}},
		"with both":         {Message: "throttled", HasRetryAfter: true, RetryAfter: time.Second, Info: &ErrorInfo{Domain: "qrdb.v1", Reason: "NOT_LEADER", Metadata: map[string]string{"leader_raft_addr": "192.0.2.2:7000"}}},
	} {
		body, err := EncodeErrorPayload(StatusResourceExhausted, p)
		if err != nil {
			t.Fatalf("%s: encode: %v", name, err)
		}
		got, err := DecodeErrorPayload(body)
		if err != nil {
			t.Fatalf("%s: decode: %v", name, err)
		}
		if !reflect.DeepEqual(got, p) {
			t.Errorf("%s: round trip = %+v, want %+v", name, got, p)
		}
	}
}

// TestEncodeErrorPayload_IsAGoogleRPCStatus: the body is the google.rpc.Status
// a gRPC caller would receive for the same refusal -- the status's gRPC code,
// the message, and the delay as a RetryInfo detail -- so any reader that knows
// google.rpc.Status reads it correctly.
func TestEncodeErrorPayload_IsAGoogleRPCStatus(t *testing.T) {
	body, err := EncodeErrorPayload(StatusResourceExhausted, ErrorPayload{Message: "locked", RetryAfter: 4 * time.Second, HasRetryAfter: true})
	if err != nil {
		t.Fatal(err)
	}
	var st spb.Status
	if err := proto.Unmarshal(body, &st); err != nil {
		t.Fatal(err)
	}
	if codes.Code(st.GetCode()) != codes.ResourceExhausted || st.GetMessage() != "locked" || len(st.GetDetails()) != 1 {
		t.Fatalf("status = %v", &st)
	}
	var ri errdetails.RetryInfo
	if err := st.GetDetails()[0].UnmarshalTo(&ri); err != nil || ri.GetRetryDelay().AsDuration() != 4*time.Second {
		t.Fatalf("RetryInfo = %v, %v", &ri, err)
	}

	unknown, err := EncodeErrorPayload(StatusUnknown+1, ErrorPayload{Message: "newer"})
	if err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(unknown, &st); err != nil || codes.Code(st.GetCode()) != codes.Unknown {
		t.Fatalf("an undeclared status's code = %v, %v; want Unknown", codes.Code(st.GetCode()), err)
	}
}

// TestEncodeErrorPayload_RepairsInvalidUTF8: a message carrying bytes that are
// not UTF-8 still makes a frame, with the bad bytes replaced.
func TestEncodeErrorPayload_RepairsInvalidUTF8(t *testing.T) {
	body, err := EncodeErrorPayload(StatusNotFound, ErrorPayload{Message: "key \xff\xfe missing"})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := DecodeErrorPayload(body)
	if err != nil || got.Message != "key \uFFFD missing" {
		t.Fatalf("decoded %q, %v", got.Message, err)
	}
}

// TestDecodeErrorPayload_RefusesMalformedBodies: bare text (a qrdb-quic/2
// body), a RetryInfo that does not decode, and an invalid delay are each an
// *PayloadDecodeError, never a message.
func TestDecodeErrorPayload_RefusesMalformedBodies(t *testing.T) {
	brokenDetail, err := proto.Marshal(&spb.Status{Message: "m", Details: []*anypb.Any{{
		TypeUrl: "type.googleapis.com/google.rpc.RetryInfo", Value: []byte{0xff},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	brokenInfo, err := proto.Marshal(&spb.Status{Message: "m", Details: []*anypb.Any{{
		TypeUrl: "type.googleapis.com/google.rpc.ErrorInfo", Value: []byte{0xff},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	invalidDelay, err := anypb.New(&errdetails.RetryInfo{RetryDelay: &durationpb.Duration{Seconds: 1, Nanos: -1}})
	if err != nil {
		t.Fatal(err)
	}
	badDelay, err := proto.Marshal(&spb.Status{Message: "m", Details: []*anypb.Any{invalidDelay}})
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string][]byte{
		"bare text":                 []byte("\xffkey not found"),
		"undecodable RetryInfo":     brokenDetail,
		"undecodable ErrorInfo":     brokenInfo,
		"a delay that is not valid": badDelay,
	} {
		_, err := DecodeErrorPayload(body)
		var decodeErr *PayloadDecodeError
		if !errors.As(err, &decodeErr) || decodeErr.Unwrap() == nil || decodeErr.Error() == "" {
			t.Errorf("%s: err = %v, want *PayloadDecodeError", name, err)
		}
	}
}

// TestDecodeErrorPayload_IgnoresOtherDetails: a detail this build does not
// read is skipped, and the RetryInfo after it is still found.
func TestDecodeErrorPayload_IgnoresOtherDetails(t *testing.T) {
	other, err := anypb.New(&errdetails.DebugInfo{Detail: "trace"})
	if err != nil {
		t.Fatal(err)
	}
	retry, err := anypb.New(&errdetails.RetryInfo{RetryDelay: durationpb.New(time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	body, err := proto.Marshal(&spb.Status{Message: "m", Details: []*anypb.Any{other, retry}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeErrorPayload(body)
	if err != nil || !got.HasRetryAfter || got.RetryAfter != time.Second {
		t.Fatalf("decoded %+v, %v", got, err)
	}
}

// TestPayloadEncodeError_Unwraps: the encode error names its cause.
func TestPayloadEncodeError_Unwraps(t *testing.T) {
	cause := errors.New("cause")
	err := &PayloadEncodeError{Err: cause}
	if !errors.Is(err, cause) || err.Error() == "" {
		t.Fatalf("err = %v", err)
	}
}

// TestErrorInfo_SealedNamesTheSealedRefusal: the sealed-window domain and
// reason make the sealed refusal, and survive the frame.
func TestErrorInfo_SealedNamesTheSealedRefusal(t *testing.T) {
	info := &ErrorInfo{Domain: sealedwindow.ErrorDomain, Reason: sealedwindow.ReasonSealed}
	if !info.Sealed() {
		t.Fatalf("%+v is not the sealed refusal", info)
	}
	body, err := EncodeErrorPayload(StatusUnavailable, ErrorPayload{Message: sealedwindow.SealedMessage, Info: info})
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeErrorPayload(body)
	if err != nil || !got.Info.Sealed() {
		t.Fatalf("decoded %+v, %v; want the sealed refusal", got, err)
	}
}

// TestErrorInfo_SealedRefusesEveryOtherInfo: no info, another reason in the
// qrdb domain, and the sealed reason in another domain are not the sealed
// refusal.
func TestErrorInfo_SealedRefusesEveryOtherInfo(t *testing.T) {
	for name, info := range map[string]*ErrorInfo{
		"no info":      nil,
		"other reason": {Domain: sealedwindow.ErrorDomain, Reason: "NOT_LEADER"},
		"other domain": {Domain: "example.com", Reason: sealedwindow.ReasonSealed},
		"empty":        {},
	} {
		if info.Sealed() {
			t.Errorf("%s: %+v reported as the sealed refusal", name, info)
		}
	}
}
