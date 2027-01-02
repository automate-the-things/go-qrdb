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

package vlogconv

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"google.golang.org/grpc"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// fakeClient answers the Vlog* RPCs with canned responses, or with err, and
// records the last request. The embedded interface is nil: any other RPC
// panics, which is what a test that reaches one should do.
type fakeClient struct {
	pb.QRDBServiceClient
	err     error
	sigType pb.VlogSignatureType
	last    any
	noKey   bool
}

func (f *fakeClient) answer(req any, resp any) (any, error) {
	f.last = req
	if f.err != nil {
		return nil, f.err
	}
	return resp, nil
}

func (f *fakeClient) VlogCreate(_ context.Context, in *pb.VlogCreateRequest, _ ...grpc.CallOption) (*pb.VlogCreateResponse, error) {
	resp := &pb.VlogCreateResponse{Log: &pb.VlogLogID{TenantId: "acme", Database: "system", Log: in.GetLog()}}
	if !f.noKey {
		resp.Key = &pb.VlogHeadKey{Version: 1, Ref: "kref", PublicKey: []byte("pk")}
	}
	r, err := f.answer(in, resp)
	return as[pb.VlogCreateResponse](r), err
}

func (f *fakeClient) VlogList(_ context.Context, in *pb.VlogListRequest, _ ...grpc.CallOption) (*pb.VlogListResponse, error) {
	r, err := f.answer(in, &pb.VlogListResponse{Logs: []*pb.VlogLogID{{Log: "a"}, {Log: "b"}}})
	return as[pb.VlogListResponse](r), err
}

func (f *fakeClient) VlogAppend(_ context.Context, in *pb.VlogAppendRequest, _ ...grpc.CallOption) (*pb.VlogAppendResponse, error) {
	r, err := f.answer(in, &pb.VlogAppendResponse{FirstIndex: 4, Count: int64(len(in.GetEntries()))})
	return as[pb.VlogAppendResponse](r), err
}

func (f *fakeClient) VlogGet(_ context.Context, in *pb.VlogGetRequest, _ ...grpc.CallOption) (*pb.VlogGetResponse, error) {
	r, err := f.answer(in, &pb.VlogGetResponse{Entries: []*pb.VlogEntry{{Index: 1, Body: []byte("b")}, {Index: 2, Expired: true}}})
	return as[pb.VlogGetResponse](r), err
}

func (f *fakeClient) VlogProveInclusion(_ context.Context, in *pb.VlogProveInclusionRequest, _ ...grpc.CallOption) (*pb.VlogInclusionProof, error) {
	r, err := f.answer(in, &pb.VlogInclusionProof{LeafIndex: in.GetLeafIndex(), TreeSize: in.GetTreeSize(), Hashes: [][]byte{[]byte("h")}})
	return as[pb.VlogInclusionProof](r), err
}

func (f *fakeClient) VlogProveConsistency(_ context.Context, in *pb.VlogProveConsistencyRequest, _ ...grpc.CallOption) (*pb.VlogConsistencyProof, error) {
	r, err := f.answer(in, &pb.VlogConsistencyProof{Size1: in.GetSize1(), Size2: in.GetSize2(), Hashes: [][]byte{[]byte("h")}})
	return as[pb.VlogConsistencyProof](r), err
}

func (f *fakeClient) VlogHead(_ context.Context, in *pb.VlogHeadRequest, _ ...grpc.CallOption) (*pb.VlogHeadResponse, error) {
	r, err := f.answer(in, &pb.VlogHeadResponse{Size: 3, Root: []byte("r"), BodiesFrom: 1, Checkpoint: []byte("cp"), CheckpointSize: 2, Report: fakeReport()})
	return as[pb.VlogHeadResponse](r), err
}

func (f *fakeClient) VlogSignHead(_ context.Context, in *pb.VlogSignHeadRequest, _ ...grpc.CallOption) (*pb.VlogSignHeadResponse, error) {
	r, err := f.answer(in, &pb.VlogSignHeadResponse{
		Head:       &pb.VlogSignedHead{Size: 3, Root: []byte("r"), KeyVersion: 2, SignatureType: f.sigType, Signature: []byte("sig")},
		Checkpoint: []byte("note"),
	})
	return as[pb.VlogSignHeadResponse](r), err
}

func (f *fakeClient) VlogAddCosignatures(_ context.Context, in *pb.VlogAddCosignaturesRequest, _ ...grpc.CallOption) (*pb.VlogAddCosignaturesResponse, error) {
	r, err := f.answer(in, &pb.VlogAddCosignaturesResponse{Checkpoint: in.GetCheckpoint(), Report: fakeReport()})
	return as[pb.VlogAddCosignaturesResponse](r), err
}

// fakeReport is the report the fake client answers, and wantReport what the
// caller makes of it.
func fakeReport() *pb.VlogCosignReport {
	return &pb.VlogCosignReport{
		Size: 2, Root: []byte("r2"), Threshold: 1, Cosigned: true,
		Cosignatures: []*pb.VlogCosignature{{Cosigner: "w1", Timestamp: 7}},
	}
}

var wantReport = vlogwire.CosignReport{
	Size: 2, Root: []byte("r2"), Threshold: 1, Cosigned: true,
	Cosignatures: []vlogwire.Cosignature{{Cosigner: "w1", Timestamp: 7}},
}

func (f *fakeClient) VlogRotateKey(_ context.Context, in *pb.VlogRotateKeyRequest, _ ...grpc.CallOption) (*pb.VlogRotateKeyResponse, error) {
	r, err := f.answer(in, &pb.VlogRotateKeyResponse{Key: &pb.VlogHeadKey{Version: 2, Ref: "kref", PublicKey: []byte("pk2")}})
	return as[pb.VlogRotateKeyResponse](r), err
}

func (f *fakeClient) VlogExpireBodies(_ context.Context, in *pb.VlogExpireBodiesRequest, _ ...grpc.CallOption) (*pb.VlogExpireBodiesResponse, error) {
	r, err := f.answer(in, &pb.VlogExpireBodiesResponse{Expired: in.GetCutoff()})
	return as[pb.VlogExpireBodiesResponse](r), err
}

// fakeWatch is the watch every fake answer carries.
func fakeWatch() *pb.VlogWatch {
	return &pb.VlogWatch{
		Origin: "o", LogKeyName: "k", LogKeys: [][]byte{[]byte("pk")},
		Cosigners: []*pb.VlogWatchCosigner{{Name: "n", Type: "ml-dsa-44", PublicKey: []byte("cpk")}},
		Signed:    true, Size: 3, Root: []byte("r"),
	}
}

// wantWatch is what the caller makes of fakeWatch.
var wantWatch = vlog.Watch{
	Origin: "o", LogKeyName: "k", LogKeys: [][]byte{[]byte("pk")},
	Cosigners: []vlog.WatchCosigner{{Name: "n", Type: "ml-dsa-44", PublicKey: []byte("cpk")}},
	Signed:    true, Size: 3, Root: []byte("r"),
}

func (f *fakeClient) VlogWatchCreate(_ context.Context, in *pb.VlogWatchCreateRequest, _ ...grpc.CallOption) (*pb.VlogWatchCreateResponse, error) {
	r, err := f.answer(in, &pb.VlogWatchCreateResponse{Watch: fakeWatch()})
	return as[pb.VlogWatchCreateResponse](r), err
}

func (f *fakeClient) VlogWatchList(_ context.Context, in *pb.VlogWatchListRequest, _ ...grpc.CallOption) (*pb.VlogWatchListResponse, error) {
	r, err := f.answer(in, &pb.VlogWatchListResponse{Watches: []*pb.VlogWatch{
		{Unreadable: &pb.VlogWatchRecordError{Origin: "u", Record: "00ff", Reason: "why"}}, fakeWatch(),
	}})
	return as[pb.VlogWatchListResponse](r), err
}

func (f *fakeClient) VlogWatchDelete(_ context.Context, in *pb.VlogWatchDeleteRequest, _ ...grpc.CallOption) (*pb.VlogWatchDeleteResponse, error) {
	r, err := f.answer(in, &pb.VlogWatchDeleteResponse{})
	return as[pb.VlogWatchDeleteResponse](r), err
}

func (f *fakeClient) VlogCosign(_ context.Context, in *pb.VlogCosignRequest, _ ...grpc.CallOption) (*pb.VlogCosignResponse, error) {
	r, err := f.answer(in, &pb.VlogCosignResponse{Signatures: []byte("lines")})
	return as[pb.VlogCosignResponse](r), err
}

func as[T any](v any) *T {
	if v == nil {
		return nil
	}
	return v.(*T)
}

// mappedError marks an error that went through the caller's MapError.
type mappedError struct {
	method string
	err    error
}

func (e *mappedError) Error() string { return e.method + ": " + e.err.Error() }
func (e *mappedError) Unwrap() error { return e.err }

func newCaller(f *fakeClient) Caller {
	return Caller{Client: f, MapError: func(method string, err error) error { return &mappedError{method: method, err: err} }}
}

// calls drives every Caller method, with a nil request when nilReq is set.
func calls(c Caller, nilReq bool) map[string]error {
	ctx := context.Background()
	out := map[string]error{}
	if nilReq {
		_, out["VlogCreate"] = c.Create(ctx, nil)
		_, out["VlogAppend"] = c.Append(ctx, nil)
		_, out["VlogGet"] = c.Get(ctx, nil)
		_, out["VlogProveInclusion"] = c.ProveInclusion(ctx, nil)
		_, out["VlogProveConsistency"] = c.ProveConsistency(ctx, nil)
		_, out["VlogHead"] = c.Head(ctx, nil)
		_, out["VlogSignHead"] = c.SignHead(ctx, nil)
		_, out["VlogAddCosignatures"] = c.AddCosignatures(ctx, nil)
		_, out["VlogRotateKey"] = c.RotateKey(ctx, nil)
		_, out["VlogExpireBodies"] = c.ExpireBodies(ctx, nil)
		_, out["VlogWatchCreate"] = c.WatchCreate(ctx, nil)
		_, out["VlogWatchList"] = c.WatchList(ctx, nil)
		_, out["VlogWatchDelete"] = c.WatchDelete(ctx, nil)
		_, out["VlogCosign"] = c.Cosign(ctx, nil)
		return out
	}
	_, out["VlogCreate"] = c.Create(ctx, &vlogwire.CreateRequest{Log: "l"})
	_, out["VlogList"] = c.List(ctx, nil)
	_, out["VlogAppend"] = c.Append(ctx, &vlogwire.AppendRequest{Log: "l"})
	_, out["VlogGet"] = c.Get(ctx, &vlogwire.GetRequest{Log: "l"})
	_, out["VlogProveInclusion"] = c.ProveInclusion(ctx, &vlogwire.InclusionRequest{Log: "l"})
	_, out["VlogProveConsistency"] = c.ProveConsistency(ctx, &vlogwire.ConsistencyRequest{Log: "l"})
	_, out["VlogHead"] = c.Head(ctx, &vlogwire.HeadRequest{Log: "l"})
	_, out["VlogSignHead"] = c.SignHead(ctx, &vlogwire.LogRequest{Log: "l"})
	_, out["VlogAddCosignatures"] = c.AddCosignatures(ctx, &vlogwire.AddCosignaturesRequest{Log: "l"})
	_, out["VlogRotateKey"] = c.RotateKey(ctx, &vlogwire.RotateKeyRequest{Log: "l"})
	_, out["VlogExpireBodies"] = c.ExpireBodies(ctx, &vlogwire.ExpireRequest{Log: "l"})
	_, out["VlogWatchCreate"] = c.WatchCreate(ctx, &vlogwire.WatchCreateRequest{Origin: "o"})
	_, out["VlogWatchList"] = c.WatchList(ctx, &vlogwire.WatchListRequest{})
	_, out["VlogWatchDelete"] = c.WatchDelete(ctx, &vlogwire.WatchDeleteRequest{Origin: "o"})
	_, out["VlogCosign"] = c.Cosign(ctx, &vlogwire.CosignRequest{Checkpoint: []byte("note")})
	return out
}

func TestCaller_ConvertsEveryRequestAndResult(t *testing.T) {
	f := &fakeClient{sigType: pb.VlogSignatureType_VLOG_SIGNATURE_TYPE_ECDSA_P256_SHA256}
	c := newCaller(f)
	ctx := context.Background()

	created, err := c.Create(ctx, &vlogwire.CreateRequest{Log: "l", Origin: "o", VerifierKeys: []string{"v"}, AllowExpireBodies: true, SigningKeyType: vlog.SignatureEd25519})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	wantCreate := &vlogwire.CreateResult{TenantID: "acme", Database: "system", Log: "l", Key: &vlogwire.HeadKey{Version: 1, PublicKey: []byte("pk")}}
	if !reflect.DeepEqual(created, wantCreate) {
		t.Fatalf("Create = %+v, want %+v", created, wantCreate)
	}
	if in := f.last.(*pb.VlogCreateRequest); in.GetOrigin() != "o" || in.GetVerifierKeys()[0] != "v" || !in.GetAllowExpireBodies() || in.GetSigningKeyType() != pb.VlogSignatureType_VLOG_SIGNATURE_TYPE_ED25519 {
		t.Fatalf("Create sent %+v", in)
	}

	list, err := c.List(ctx, &vlogwire.ListRequest{})
	if err != nil || !reflect.DeepEqual(list.Logs, []string{"a", "b"}) {
		t.Fatalf("List = %+v, %v", list, err)
	}

	appended, err := c.Append(ctx, &vlogwire.AppendRequest{Log: "l", Entries: [][]byte{[]byte("x"), []byte("y")}})
	if err != nil || *appended != (vlogwire.AppendResult{FirstIndex: 4, Count: 2}) {
		t.Fatalf("Append = %+v, %v", appended, err)
	}

	got, err := c.Get(ctx, &vlogwire.GetRequest{Log: "l", From: 1, Limit: 7})
	wantEntries := []vlogwire.Entry{{Index: 1, Body: []byte("b")}, {Index: 2, Expired: true}}
	if err != nil || !reflect.DeepEqual(got.Entries, wantEntries) {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	if in := f.last.(*pb.VlogGetRequest); in.GetFrom() != 1 || in.GetLimit() != 7 {
		t.Fatalf("Get sent %+v", in)
	}

	incl, err := c.ProveInclusion(ctx, &vlogwire.InclusionRequest{Log: "l", Index: 2, Size: 5})
	if err != nil || incl.Index != 2 || incl.Size != 5 || len(incl.Hashes) != 1 {
		t.Fatalf("ProveInclusion = %+v, %v", incl, err)
	}

	cons, err := c.ProveConsistency(ctx, &vlogwire.ConsistencyRequest{Log: "l", Size1: 2, Size2: 5})
	if err != nil || cons.Size1 != 2 || cons.Size2 != 5 || len(cons.Hashes) != 1 {
		t.Fatalf("ProveConsistency = %+v, %v", cons, err)
	}

	head, err := c.Head(ctx, &vlogwire.HeadRequest{Log: "l", Cosigned: true})
	wantHead := &vlogwire.Head{Size: 3, Root: []byte("r"), BodiesFrom: 1, Checkpoint: []byte("cp"), CheckpointSize: 2, Report: &wantReport}
	if err != nil || !reflect.DeepEqual(head, wantHead) {
		t.Fatalf("Head = %+v, %v", head, err)
	}
	if in := f.last.(*pb.VlogHeadRequest); in.GetLog() != "l" || !in.GetCosigned() {
		t.Fatalf("Head sent %+v", in)
	}

	added, err := c.AddCosignatures(ctx, &vlogwire.AddCosignaturesRequest{Log: "l", Checkpoint: []byte("note")})
	if err != nil || !reflect.DeepEqual(added, &vlogwire.AddCosignaturesResult{Checkpoint: []byte("note"), Report: wantReport}) {
		t.Fatalf("AddCosignatures = %+v, %v", added, err)
	}
	if in := f.last.(*pb.VlogAddCosignaturesRequest); in.GetLog() != "l" {
		t.Fatalf("AddCosignatures sent %+v", in)
	}

	signed, err := c.SignHead(ctx, &vlogwire.LogRequest{Log: "l"})
	wantSigned := &vlogwire.SignHeadResult{
		Head:       vlog.SignedHead{Size: 3, Root: []byte("r"), KeyVersion: 2, SignatureType: vlog.SignatureECDSAP256SHA256, Signature: []byte("sig")},
		Checkpoint: []byte("note"),
	}
	if err != nil || !reflect.DeepEqual(signed, wantSigned) {
		t.Fatalf("SignHead = %+v, %v", signed, err)
	}

	rotated, err := c.RotateKey(ctx, &vlogwire.RotateKeyRequest{Log: "l", SigningKeyType: vlog.SignatureECDSAP256SHA256})
	if err != nil || !reflect.DeepEqual(rotated.Key, vlogwire.HeadKey{Version: 2, PublicKey: []byte("pk2")}) {
		t.Fatalf("RotateKey = %+v, %v", rotated, err)
	}
	if in := f.last.(*pb.VlogRotateKeyRequest); in.GetSigningKeyType() != pb.VlogSignatureType_VLOG_SIGNATURE_TYPE_ECDSA_P256_SHA256 {
		t.Fatalf("RotateKey sent %+v", in)
	}

	expired, err := c.ExpireBodies(ctx, &vlogwire.ExpireRequest{Log: "l", Cutoff: 9})
	if err != nil || expired.Expired != 9 {
		t.Fatalf("ExpireBodies = %+v, %v", expired, err)
	}

	watched, err := c.WatchCreate(ctx, &vlogwire.WatchCreateRequest{Origin: "o", LogKeyName: "k", LogKeys: [][]byte{[]byte("pk")}, Cosigners: []vlog.WatchCosigner{{Name: "n", Type: "ml-dsa-44"}}})
	if err != nil || !reflect.DeepEqual(*watched, wantWatch) {
		t.Fatalf("WatchCreate = %+v, %v; want %+v", watched, err, wantWatch)
	}
	if in := f.last.(*pb.VlogWatchCreateRequest); in.GetOrigin() != "o" || in.GetLogKeyName() != "k" || string(in.GetLogKeys()[0]) != "pk" || in.GetCosigners()[0].GetName() != "n" || in.GetCosigners()[0].GetType() != "ml-dsa-44" {
		t.Fatalf("WatchCreate sent %+v", in)
	}
	watches, err := c.WatchList(ctx, &vlogwire.WatchListRequest{})
	unreadable := vlog.Watch{Unreadable: &vlog.WatchRecordError{Origin: "u", Record: "00ff", Reason: "why"}}
	if err != nil || !reflect.DeepEqual(watches.Watches, []vlog.Watch{unreadable, wantWatch}) {
		t.Fatalf("WatchList = %+v, %v", watches, err)
	}
	if _, err := c.WatchDelete(ctx, &vlogwire.WatchDeleteRequest{Origin: "o"}); err != nil {
		t.Fatalf("WatchDelete: %v", err)
	}
	if in := f.last.(*pb.VlogWatchDeleteRequest); in.GetOrigin() != "o" {
		t.Fatalf("WatchDelete sent %+v", in)
	}
	cosigned, err := c.Cosign(ctx, &vlogwire.CosignRequest{Checkpoint: []byte("note"), OldSize: 2, Consistency: [][]byte{[]byte("h")}})
	if err != nil || string(cosigned.Signatures) != "lines" {
		t.Fatalf("Cosign = %+v, %v", cosigned, err)
	}
	if in := f.last.(*pb.VlogCosignRequest); string(in.GetCheckpoint()) != "note" || in.GetOldSize() != 2 || len(in.GetConsistency()) != 1 {
		t.Fatalf("Cosign sent %+v", in)
	}
}

func TestCaller_CreateWithoutAKeyAnswersNoKey(t *testing.T) {
	created, err := newCaller(&fakeClient{noKey: true}).Create(context.Background(), &vlogwire.CreateRequest{Log: "l"})
	if err != nil || created.Key != nil {
		t.Fatalf("Create = %+v, %v; want no key", created, err)
	}
}

func TestCaller_NilRequestIsRefusedBeforeTheRPC(t *testing.T) {
	f := &fakeClient{}
	for method, err := range calls(newCaller(f), true) {
		var re *transport.RequestError
		var nre *transport.NilRequestError
		if !errors.As(err, &re) || re.Method != method || !errors.As(err, &nre) {
			t.Errorf("%s: err = %v, want RequestError{%s, NilRequestError}", method, err, method)
		}
	}
	if f.last != nil {
		t.Fatalf("a nil request reached the client: %+v", f.last)
	}
}

func TestCaller_RPCErrorsGoThroughMapError(t *testing.T) {
	cause := errors.New("unavailable")
	for method, err := range calls(newCaller(&fakeClient{err: cause}), false) {
		var me *mappedError
		if !errors.As(err, &me) || me.method != method || !errors.Is(err, cause) {
			t.Errorf("%s: err = %v, want the cause mapped under %s", method, err, method)
		}
	}
}

func TestCaller_UnsupportedKeyTypeIsRefusedBeforeTheRPC(t *testing.T) {
	f := &fakeClient{}
	c := newCaller(f)
	_, createErr := c.Create(context.Background(), &vlogwire.CreateRequest{Log: "l", SigningKeyType: "rsa"})
	_, rotateErr := c.RotateKey(context.Background(), &vlogwire.RotateKeyRequest{Log: "l", SigningKeyType: "rsa"})
	for method, err := range map[string]error{"VlogCreate": createErr, "VlogRotateKey": rotateErr} {
		var re *transport.RequestError
		var uk *vlog.UnsupportedKeyTypeError
		if !errors.As(err, &re) || re.Method != method || !errors.As(err, &uk) || uk.Type != "rsa" {
			t.Errorf("%s: err = %v, want RequestError{UnsupportedKeyTypeError{rsa}}", method, err)
		}
	}
	if f.last != nil {
		t.Fatalf("an unsupported key type reached the client: %+v", f.last)
	}
}

func TestCaller_SignedHeadWithAnUnknownSignatureTypeIsRefused(t *testing.T) {
	_, err := newCaller(&fakeClient{}).SignHead(context.Background(), &vlogwire.LogRequest{Log: "l"})
	var uk *vlog.UnsupportedKeyTypeError
	if !errors.As(err, &uk) || uk.Type != pb.VlogSignatureType_VLOG_SIGNATURE_TYPE_UNSPECIFIED.String() {
		t.Fatalf("SignHead err = %v, want UnsupportedKeyTypeError for UNSPECIFIED", err)
	}
}

func TestSignatureTypeMaps_AreInverseOverEverySignedType(t *testing.T) {
	for proto, sig := range signatureTypeFromProto {
		if signatureTypeToProto[sig] != proto {
			t.Errorf("%s maps to %v, back to %v", proto, sig, signatureTypeToProto[sig])
		}
	}
	if len(signatureTypeToProto) != len(signatureTypeFromProto)+1 {
		t.Fatalf("to-proto has %d types, from-proto %d; want exactly the unkeyed one more", len(signatureTypeToProto), len(signatureTypeFromProto))
	}
}
