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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/api/dekwire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.DEKClient = (*Transport)(nil)

// DEKClient implementation: direct calls into the injected
// service.DEKServicer. The tenant acted on is the one bound to ctx (see
// sdk.ContextWithTenant), or the system tenant when none is bound; a request
// naming any other tenant is refused by the service.

// TenantDEKStatus returns the caller's keyring versions.
func (t *Transport) TenantDEKStatus(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKStatusResponse, error) {
	ctx, err := t.admit(ctx, "TenantDEKStatus")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "TenantDEKStatus"); err != nil {
		return nil, err
	}
	if err := t.dekReady("TenantDEKStatus", req == nil); err != nil {
		return nil, err
	}
	st, err := t.dekSvc.Status(ctx, req.TenantID, req.KeyName)
	if err != nil {
		return nil, err
	}
	return dekwire.Status(st), nil
}

// TenantDEKRotate adds a key version and makes it current.
func (t *Transport) TenantDEKRotate(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKStatusResponse, error) {
	ctx, err := t.admit(ctx, "TenantDEKRotate")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "TenantDEKRotate"); err != nil {
		return nil, err
	}
	if err := t.dekReady("TenantDEKRotate", req == nil); err != nil {
		return nil, err
	}
	st, err := t.dekSvc.Rotate(ctx, req.TenantID, req.KeyName)
	if err != nil {
		return nil, err
	}
	return dekwire.Status(st), nil
}

// TenantDEKRetire destroys an old key version.
func (t *Transport) TenantDEKRetire(ctx context.Context, req *transport.TenantDEKRetireRequest) (*transport.TenantDEKStatusResponse, error) {
	ctx, err := t.admit(ctx, "TenantDEKRetire")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "TenantDEKRetire"); err != nil {
		return nil, err
	}
	if err := t.dekReady("TenantDEKRetire", req == nil); err != nil {
		return nil, err
	}
	st, err := t.dekSvc.Retire(ctx, req.TenantID, req.Version)
	if err != nil {
		return nil, err
	}
	return dekwire.Status(st), nil
}

// TenantDEKEncrypt seals plaintext under the current key version.
func (t *Transport) TenantDEKEncrypt(ctx context.Context, req *transport.TenantDEKEncryptRequest) (*transport.TenantDEKEncryptResponse, error) {
	ctx, err := t.admit(ctx, "TenantDEKEncrypt")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "TenantDEKEncrypt"); err != nil {
		return nil, err
	}
	if err := t.dekReady("TenantDEKEncrypt", req == nil); err != nil {
		return nil, err
	}
	sealed, err := t.dekSvc.Encrypt(ctx, req.TenantID, req.KeyName, req.Plaintext, req.AAD)
	if err != nil {
		return nil, err
	}
	return dekwire.Encrypt(sealed), nil
}

// TenantDEKDecrypt opens a ciphertext sealed for the caller's tenant.
func (t *Transport) TenantDEKDecrypt(ctx context.Context, req *transport.TenantDEKDecryptRequest) (*transport.TenantDEKDecryptResponse, error) {
	ctx, err := t.admit(ctx, "TenantDEKDecrypt")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "TenantDEKDecrypt"); err != nil {
		return nil, err
	}
	if err := t.dekReady("TenantDEKDecrypt", req == nil); err != nil {
		return nil, err
	}
	opened, err := t.dekSvc.Decrypt(ctx, req.TenantID, req.KeyName, req.Ciphertext, req.AAD)
	if err != nil {
		return nil, err
	}
	return dekwire.Decrypt(opened), nil
}

// TenantDEKRewrap re-seals a ciphertext under the current key version.
func (t *Transport) TenantDEKRewrap(ctx context.Context, req *transport.TenantDEKRewrapRequest) (*transport.TenantDEKRewrapResponse, error) {
	ctx, err := t.admit(ctx, "TenantDEKRewrap")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "TenantDEKRewrap"); err != nil {
		return nil, err
	}
	if err := t.dekReady("TenantDEKRewrap", req == nil); err != nil {
		return nil, err
	}
	rw, err := t.dekSvc.Rewrap(ctx, req.TenantID, req.Ciphertext, req.AAD)
	if err != nil {
		return nil, err
	}
	return dekwire.Rewrap(rw), nil
}

// TenantDEKCreateKey creates a named key at version 1 beside the tenant's
// default keyring. The result names the key; it carries no key material.
func (t *Transport) TenantDEKCreateKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKKey, error) {
	ctx, err := t.admit(ctx, "TenantDEKCreateKey")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "TenantDEKCreateKey"); err != nil {
		return nil, err
	}
	if err := t.dekReady("TenantDEKCreateKey", req == nil); err != nil {
		return nil, err
	}
	st, err := t.dekSvc.CreateKey(ctx, req.TenantID, req.KeyName)
	if err != nil {
		return nil, err
	}
	key := dekwire.Key(dekwire.KeyInfoOf(st))
	return &key, nil
}

// TenantDEKListKeys lists the tenant's named keys, sorted by name.
func (t *Transport) TenantDEKListKeys(ctx context.Context, req *transport.TenantDEKRequest) (*transport.TenantDEKListKeysResponse, error) {
	ctx, err := t.admit(ctx, "TenantDEKListKeys")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "TenantDEKListKeys"); err != nil {
		return nil, err
	}
	if err := t.dekReady("TenantDEKListKeys", req == nil); err != nil {
		return nil, err
	}
	keys, err := t.dekSvc.ListKeys(ctx, req.TenantID)
	if err != nil {
		return nil, err
	}
	return dekwire.ListKeys(keys), nil
}

// TenantDEKDisableKey disables a named key: encrypt, decrypt and rotate
// under its name are refused from then on.
func (t *Transport) TenantDEKDisableKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	ctx, err := t.admit(ctx, "TenantDEKDisableKey")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "TenantDEKDisableKey"); err != nil {
		return nil, err
	}
	if err := t.dekReady("TenantDEKDisableKey", req == nil); err != nil {
		return nil, err
	}
	st, err := t.dekSvc.DisableKey(ctx, req.TenantID, req.KeyName)
	if err != nil {
		return nil, err
	}
	return dekwire.Status(st), nil
}

// TenantDEKDestroyKey destroys the key of every version of a named key. The
// name stays taken and the result is the tombstone's status.
func (t *Transport) TenantDEKDestroyKey(ctx context.Context, req *transport.TenantDEKKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	ctx, err := t.admit(ctx, "TenantDEKDestroyKey")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "TenantDEKDestroyKey"); err != nil {
		return nil, err
	}
	if err := t.dekReady("TenantDEKDestroyKey", req == nil); err != nil {
		return nil, err
	}
	st, err := t.dekSvc.DestroyKey(ctx, req.TenantID, req.KeyName)
	if err != nil {
		return nil, err
	}
	return dekwire.Status(st), nil
}

// TenantDEKRewrapKey wraps the key of one version again under the currently
// configured wrapping key.
func (t *Transport) TenantDEKRewrapKey(ctx context.Context, req *transport.TenantDEKRewrapKeyRequest) (*transport.TenantDEKStatusResponse, error) {
	ctx, err := t.admit(ctx, "TenantDEKRewrapKey")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "TenantDEKRewrapKey"); err != nil {
		return nil, err
	}
	if err := t.dekReady("TenantDEKRewrapKey", req == nil); err != nil {
		return nil, err
	}
	st, err := t.dekSvc.RewrapKey(ctx, req.TenantID, req.KeyName, req.Version)
	if err != nil {
		return nil, err
	}
	return dekwire.Status(st), nil
}

// dekReady checks the transport is open, the service is wired and the
// request is non-nil.
func (t *Transport) dekReady(method string, nilRequest bool) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if t.dekSvc == nil {
		return &NilServiceError{Service: "DEKServicer"}
	}
	if nilRequest {
		return &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
	}
	return nil
}

// dekRequestHandler adapts a typed keyring method to the generic Request
// dispatch.
func dekRequestHandler[Req, Resp any](method string, call func(*Transport, context.Context, *Req) (*Resp, error)) requestHandler {
	return func(ctx context.Context, t *Transport, req, resp any) error {
		r, ok := req.(*Req)
		if !ok {
			return &InvalidRequestError{Method: method}
		}
		result, err := call(t, ctx, r)
		if err != nil {
			return err
		}
		if out, ok := resp.(**Resp); ok {
			*out = result
		}
		return nil
	}
}

// WithDEKService injects the tenant DEK keyring service into the transport.
func WithDEKService(svc service.DEKServicer) Option {
	return func(t *Transport) {
		t.dekSvc = svc
	}
}
