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

package quic

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// lifecycleFrames answers every verb with answer (or err) and records the
// verb and payload the transport sent.
type lifecycleFrames struct {
	answer []byte
	err    error
	verbs  []string
	sent   map[string][]byte
}

func (f *lifecycleFrames) send(_ context.Context, verb, _ string, payload []byte) (uint16, []byte, error) {
	f.verbs = append(f.verbs, verb)
	if f.sent == nil {
		f.sent = map[string][]byte{}
	}
	f.sent[verb] = payload
	if f.err != nil {
		return 0, nil, f.err
	}
	return 0, f.answer, nil
}

// quicLifecycleCalls drives every lifecycle verb with a request named name.
func quicLifecycleCalls(tr *Transport, name string) map[string]func() error {
	ctx := context.Background()
	return map[string]func() error{
		"credential.SoftDelete": func() error {
			return tr.CredentialSoftDelete(ctx, &transport.CredentialSoftDeleteRequest{Name: name})
		},
		"credential.Undelete": func() error {
			return tr.CredentialUndelete(ctx, &transport.CredentialUndeleteRequest{Name: name})
		},
		"credential.DestroyVersions": func() error {
			return tr.CredentialDestroyVersions(ctx, &transport.CredentialDestroyVersionsRequest{Name: name, Versions: []uint64{1, 2}})
		},
		"credential.SetMetadata": func() error {
			return tr.CredentialSetMetadata(ctx, &transport.CredentialSetMetadataRequest{Name: name, Metadata: map[string]string{"k": "v"}})
		},
		"credential.Describe": func() error {
			resp, err := tr.CredentialDescribe(ctx, &transport.CredentialDescribeRequest{Name: name})
			if err == nil && resp == nil {
				return errors.New("Describe returned neither a response nor an error")
			}
			return err
		},
	}
}

func TestQUICCredentialLifecycle_SendsEachVerb(t *testing.T) {
	answer, err := proto.Marshal(&pb.CredentialDescribeResponse{Name: "db-pass", CurrentVersion: 3})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	frames := &lifecycleFrames{answer: answer}
	tr := NewFrameTransport("", frames.send)
	for verb, call := range quicLifecycleCalls(tr, "db-pass") {
		if err := call(); err != nil {
			t.Fatalf("%s: %v", verb, err)
		}
	}
	for verb := range quicLifecycleCalls(tr, "db-pass") {
		if len(frames.sent[verb]) == 0 {
			t.Fatalf("%s: no payload reached the sender (verbs %v)", verb, frames.verbs)
		}
	}
	got, err := tr.CredentialDescribe(context.Background(), &transport.CredentialDescribeRequest{Name: "db-pass"})
	if err != nil {
		t.Fatalf("CredentialDescribe: %v", err)
	}
	if got.Name != "db-pass" || got.CurrentVersion != 3 {
		t.Fatalf("Describe = %+v, want db-pass v3", got)
	}
}

func TestQUICCredentialLifecycle_SurfacesTheSendersError(t *testing.T) {
	tr := NewFrameTransport("", (&lifecycleFrames{err: failure{}}).send)
	for verb, call := range quicLifecycleCalls(tr, "x") {
		if err := call(); !errors.As(err, new(failure)) {
			t.Errorf("%s = %v; want the sender's failure", verb, err)
		}
	}
}

func TestQUICCredentialLifecycle_DescribeRefusesABadAnswer(t *testing.T) {
	tr := NewFrameTransport("", (&lifecycleFrames{answer: []byte{0xff, 0xff, 0xff}}).send)
	resp, err := tr.CredentialDescribe(context.Background(), &transport.CredentialDescribeRequest{Name: "x"})
	if resp != nil || !errors.As(err, new(*unmarshalError)) {
		t.Fatalf("CredentialDescribe = %v, %v; want *unmarshalError", resp, err)
	}
}

func TestQUICCredentialLifecycle_RefusesAnUnencodableName(t *testing.T) {
	frames := &lifecycleFrames{}
	tr := NewFrameTransport("", frames.send)
	for verb, call := range quicLifecycleCalls(tr, "\xff") {
		if err := call(); !errors.As(err, new(*marshalError)) {
			t.Errorf("%s = %v; want *marshalError", verb, err)
		}
	}
	if len(frames.verbs) != 0 {
		t.Fatalf("unencodable request reached the sender: %v", frames.verbs)
	}
}

func TestQUICCredentialLifecycle_RefusesANilRequest(t *testing.T) {
	frames := &lifecycleFrames{}
	tr := NewFrameTransport("", frames.send)
	ctx := context.Background()
	calls := map[string]func() error{
		"CredentialSoftDelete":      func() error { return tr.CredentialSoftDelete(ctx, nil) },
		"CredentialUndelete":        func() error { return tr.CredentialUndelete(ctx, nil) },
		"CredentialDestroyVersions": func() error { return tr.CredentialDestroyVersions(ctx, nil) },
		"CredentialSetMetadata":     func() error { return tr.CredentialSetMetadata(ctx, nil) },
		"CredentialDescribe": func() error {
			_, err := tr.CredentialDescribe(ctx, nil)
			return err
		},
	}
	for method, call := range calls {
		err := call()
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || reqErr.Method != method {
			t.Errorf("%s = %v; want a RequestError naming %s", method, err, method)
		}
		if !errors.As(err, new(*nilCredentialRequestError)) {
			t.Errorf("%s = %v; want *nilCredentialRequestError inside", method, err)
		}
	}
	if len(frames.verbs) != 0 {
		t.Fatalf("nil request reached the sender: %v", frames.verbs)
	}
}

func TestQUICCredentialLifecycle_RefusesOnceClosed(t *testing.T) {
	frames := &lifecycleFrames{}
	tr := NewFrameTransport("", frames.send)
	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for verb, call := range quicLifecycleCalls(tr, "x") {
		if err := call(); !errors.As(err, new(*transport.ClosedError)) {
			t.Errorf("%s = %v; want *transport.ClosedError", verb, err)
		}
	}
	if len(frames.verbs) != 0 {
		t.Fatalf("closed transport reached the sender: %v", frames.verbs)
	}
}
