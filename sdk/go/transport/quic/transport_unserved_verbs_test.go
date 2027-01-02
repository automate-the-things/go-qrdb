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

package quic

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// jsonVerbCalls are the JSON-framed verbs: vlog, pending activation, cert
// binding activation and the permission catalog. Each returns the error and
// whether a non-nil result came back.
func jsonVerbCalls(tr *Transport) map[string]func() (bool, error) {
	ctx := context.Background()
	return map[string]func() (bool, error){
		"vlog.Create": func() (bool, error) {
			r, err := tr.VlogCreate(ctx, &vlogwire.CreateRequest{})
			return r != nil, err
		},
		"vlog.List": func() (bool, error) {
			r, err := tr.VlogList(ctx, &vlogwire.ListRequest{})
			return r != nil, err
		},
		"vlog.Append": func() (bool, error) {
			r, err := tr.VlogAppend(ctx, &vlogwire.AppendRequest{})
			return r != nil, err
		},
		"vlog.Get": func() (bool, error) {
			r, err := tr.VlogGet(ctx, &vlogwire.GetRequest{})
			return r != nil, err
		},
		"vlog.ProveInclusion": func() (bool, error) {
			r, err := tr.VlogProveInclusion(ctx, &vlogwire.InclusionRequest{})
			return r != nil, err
		},
		"vlog.ProveConsistency": func() (bool, error) {
			r, err := tr.VlogProveConsistency(ctx, &vlogwire.ConsistencyRequest{})
			return r != nil, err
		},
		"vlog.Head": func() (bool, error) {
			r, err := tr.VlogHead(ctx, &vlogwire.HeadRequest{})
			return r != nil, err
		},
		"vlog.SignHead": func() (bool, error) {
			r, err := tr.VlogSignHead(ctx, &vlogwire.LogRequest{})
			return r != nil, err
		},
		"vlog.WatchCreate": func() (bool, error) {
			r, err := tr.VlogWatchCreate(ctx, &vlogwire.WatchCreateRequest{})
			return r != nil, err
		},
		"vlog.WatchList": func() (bool, error) {
			r, err := tr.VlogWatchList(ctx, &vlogwire.WatchListRequest{})
			return r != nil, err
		},
		"vlog.WatchDelete": func() (bool, error) {
			r, err := tr.VlogWatchDelete(ctx, &vlogwire.WatchDeleteRequest{})
			return r != nil, err
		},
		"vlog.Cosign": func() (bool, error) {
			r, err := tr.VlogCosign(ctx, &vlogwire.CosignRequest{})
			return r != nil, err
		},
		"vlog.AddCosignatures": func() (bool, error) {
			r, err := tr.VlogAddCosignatures(ctx, &vlogwire.AddCosignaturesRequest{})
			return r != nil, err
		},
		"vlog.RotateKey": func() (bool, error) {
			r, err := tr.VlogRotateKey(ctx, &vlogwire.RotateKeyRequest{})
			return r != nil, err
		},
		"vlog.ExpireBodies": func() (bool, error) {
			r, err := tr.VlogExpireBodies(ctx, &vlogwire.ExpireRequest{})
			return r != nil, err
		},
		"user.ActivatePending": func() (bool, error) {
			r, err := tr.ActivatePending(ctx, 7)
			return r != nil, err
		},
		"user.ActivateWithCertBinding": func() (bool, error) {
			r, err := tr.ActivateWithCertBinding(ctx, 7, "thumb", 0)
			return r != nil, err
		},
		"role.ListPermissionCatalog": func() (bool, error) {
			r, err := rbacEndpoints{t: tr}.ListPermissionCatalog(ctx)
			return r != nil, err
		},
	}
}

func TestQUICJSONVerbs_DecodeTheAnswer(t *testing.T) {
	frames := &lifecycleFrames{answer: []byte(`{"permissions":[]}`)}
	tr := NewFrameTransport("", frames.send)
	for verb, call := range jsonVerbCalls(tr) {
		gotResult, err := call()
		if err != nil || !gotResult {
			t.Errorf("%s = %v, %v; want a result and no error", verb, gotResult, err)
		}
		if _, sent := frames.sent[verb]; !sent {
			t.Errorf("%s: the verb never reached the sender (verbs %v)", verb, frames.verbs)
		}
	}
	if tr.PermissionClient() == nil {
		t.Fatal("PermissionClient returned nil")
	}
}

func TestQUICJSONVerbs_SurfaceTheSendersError(t *testing.T) {
	tr := NewFrameTransport("", (&lifecycleFrames{err: failure{}}).send)
	for verb, call := range jsonVerbCalls(tr) {
		gotResult, err := call()
		if !errors.As(err, new(failure)) || gotResult {
			t.Errorf("%s = %v, %v; want the sender's failure and no result", verb, gotResult, err)
		}
	}
}

func TestQUICJSONVerbs_RefuseABadAnswer(t *testing.T) {
	tr := NewFrameTransport("", (&lifecycleFrames{answer: []byte(`{"permissions":`)}).send)
	for verb, call := range jsonVerbCalls(tr) {
		gotResult, err := call()
		if !errors.As(err, new(*UnmarshalError)) || gotResult {
			t.Errorf("%s = %v, %v; want *UnmarshalError and no result", verb, gotResult, err)
		}
	}
}

func TestQUICJSONVerbs_RefuseOnceClosed(t *testing.T) {
	frames := &lifecycleFrames{}
	tr := NewFrameTransport("", frames.send)
	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for verb, call := range jsonVerbCalls(tr) {
		gotResult, err := call()
		if !errors.As(err, new(*transport.ClosedError)) || gotResult {
			t.Errorf("%s = %v, %v; want *transport.ClosedError and no result", verb, gotResult, err)
		}
	}
	if len(frames.verbs) != 0 {
		t.Fatalf("closed transport reached the sender: %v", frames.verbs)
	}
}

func TestQUICVlog_RefusesANilRequest(t *testing.T) {
	frames := &lifecycleFrames{}
	tr := NewFrameTransport("", frames.send)
	ctx := context.Background()
	calls := map[string]func() error{
		"VlogCreate":           func() error { _, err := tr.VlogCreate(ctx, nil); return err },
		"VlogAppend":           func() error { _, err := tr.VlogAppend(ctx, nil); return err },
		"VlogGet":              func() error { _, err := tr.VlogGet(ctx, nil); return err },
		"VlogProveInclusion":   func() error { _, err := tr.VlogProveInclusion(ctx, nil); return err },
		"VlogProveConsistency": func() error { _, err := tr.VlogProveConsistency(ctx, nil); return err },
		"VlogHead":             func() error { _, err := tr.VlogHead(ctx, nil); return err },
		"VlogSignHead":         func() error { _, err := tr.VlogSignHead(ctx, nil); return err },
		"VlogAddCosignatures":  func() error { _, err := tr.VlogAddCosignatures(ctx, nil); return err },
		"VlogWatchCreate":      func() error { _, err := tr.VlogWatchCreate(ctx, nil); return err },
		"VlogWatchList":        func() error { _, err := tr.VlogWatchList(ctx, nil); return err },
		"VlogWatchDelete":      func() error { _, err := tr.VlogWatchDelete(ctx, nil); return err },
		"VlogCosign":           func() error { _, err := tr.VlogCosign(ctx, nil); return err },
		"VlogRotateKey":        func() error { _, err := tr.VlogRotateKey(ctx, nil); return err },
		"VlogExpireBodies":     func() error { _, err := tr.VlogExpireBodies(ctx, nil); return err },
	}
	for name, call := range calls {
		err := call()
		if err == nil || errors.As(err, new(*transport.ClosedError)) {
			t.Errorf("%s(nil) = %v; want a nil-request refusal", name, err)
		}
	}
	if len(frames.verbs) != 0 {
		t.Fatalf("nil request reached the sender: %v", frames.verbs)
	}
}

func TestQUICVlogList_NilRequestListsEverything(t *testing.T) {
	frames := &lifecycleFrames{answer: []byte(`{}`)}
	tr := NewFrameTransport("", frames.send)
	got, err := tr.VlogList(context.Background(), nil)
	if err != nil || got == nil {
		t.Fatalf("VlogList(nil) = %v, %v; want an empty-request listing", got, err)
	}
	if string(frames.sent["vlog.List"]) != "{}" {
		t.Fatalf("VlogList(nil) sent %q; want the empty request {}", frames.sent["vlog.List"])
	}
}

func TestQUICReconcileDeletedTenants_Refusals(t *testing.T) {
	ctx := context.Background()

	failing := NewFrameTransport("", (&lifecycleFrames{err: failure{}}).send)
	if got, err := failing.ReconcileDeletedTenants(ctx); !errors.As(err, new(failure)) || got != nil {
		t.Errorf("sender failure: ReconcileDeletedTenants = %v, %v; want the sender's failure", got, err)
	}

	garbled := NewFrameTransport("", (&lifecycleFrames{answer: []byte{0xff, 0xff, 0xff}}).send)
	got, err := garbled.ReconcileDeletedTenants(ctx)
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr.Method != "ReconcileDeletedTenants" || got != nil {
		t.Errorf("bad answer: ReconcileDeletedTenants = %v, %v; want a RequestError naming it", got, err)
	}

	frames := &lifecycleFrames{}
	closed := NewFrameTransport("", frames.send)
	if err := closed.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got, err := closed.ReconcileDeletedTenants(ctx); !errors.As(err, new(*transport.ClosedError)) || got != nil {
		t.Errorf("closed: ReconcileDeletedTenants = %v, %v; want *transport.ClosedError", got, err)
	}
	if len(frames.verbs) != 0 {
		t.Fatalf("closed transport reached the sender: %v", frames.verbs)
	}
}
