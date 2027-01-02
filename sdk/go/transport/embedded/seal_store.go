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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// SealStorePut stores a secret in the seal store.
func (t *Transport) SealStorePut(ctx context.Context, req *transport.SealStorePutRequest) error {
	ctx, err := t.admit(ctx, "SealStorePut")
	if err != nil {
		return err
	}
	if err := t.authorize(ctx, "SealStorePut"); err != nil {
		return err
	}
	if t.sealStoreSvc == nil {
		return &NilServiceError{Service: "SealStore"}
	}
	if t.life != nil {
		release, err := t.life.enter()
		if err != nil {
			return err
		}
		defer release()
	}
	return t.sealStoreSvc.Put(ctx, req.Name, req.Secret)
}

// SealStoreGet retrieves a secret from the seal store.
func (t *Transport) SealStoreGet(ctx context.Context, req *transport.SealStoreGetRequest) (*transport.SealStoreGetResponse, error) {
	ctx, err := t.admit(ctx, "SealStoreGet")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "SealStoreGet"); err != nil {
		return nil, err
	}
	if t.sealStoreSvc == nil {
		return nil, &NilServiceError{Service: "SealStore"}
	}
	if t.life != nil {
		release, err := t.life.enter()
		if err != nil {
			return nil, err
		}
		defer release()
	}
	secret, err := t.sealStoreSvc.Get(ctx, req.Name)
	if err != nil {
		return nil, err
	}
	return &transport.SealStoreGetResponse{
		Name:   req.Name,
		Secret: secret,
	}, nil
}

// SealStoreDelete deletes a secret from the seal store.
func (t *Transport) SealStoreDelete(ctx context.Context, req *transport.SealStoreDeleteRequest) error {
	ctx, err := t.admit(ctx, "SealStoreDelete")
	if err != nil {
		return err
	}
	if err := t.authorize(ctx, "SealStoreDelete"); err != nil {
		return err
	}
	if t.sealStoreSvc == nil {
		return &NilServiceError{Service: "SealStore"}
	}
	if t.life != nil {
		release, err := t.life.enter()
		if err != nil {
			return err
		}
		defer release()
	}
	return t.sealStoreSvc.Delete(ctx, req.Name)
}

// SealStoreList lists all stored secret names.
func (t *Transport) SealStoreList(ctx context.Context) (*transport.SealStoreListResponse, error) {
	ctx, err := t.admit(ctx, "SealStoreList")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "SealStoreList"); err != nil {
		return nil, err
	}
	if t.sealStoreSvc == nil {
		return nil, &NilServiceError{Service: "SealStore"}
	}
	if t.life != nil {
		release, err := t.life.enter()
		if err != nil {
			return nil, err
		}
		defer release()
	}
	names, err := t.sealStoreSvc.List(ctx)
	if err != nil {
		return nil, err
	}
	return &transport.SealStoreListResponse{
		Names: names,
	}, nil
}

// SealStoreReseal reseals a secret with the current sealing key.
func (t *Transport) SealStoreReseal(ctx context.Context, req *transport.SealStoreResealRequest) error {
	ctx, err := t.admit(ctx, "SealStoreReseal")
	if err != nil {
		return err
	}
	if err := t.authorize(ctx, "SealStoreReseal"); err != nil {
		return err
	}
	if t.sealStoreSvc == nil {
		return &NilServiceError{Service: "SealStore"}
	}
	if t.life != nil {
		release, err := t.life.enter()
		if err != nil {
			return err
		}
		defer release()
	}
	return t.sealStoreSvc.Reseal(ctx, req.Name)
}

// SealStoreStatus returns the seal store status.
func (t *Transport) SealStoreStatus(ctx context.Context) (*transport.SealStoreStatusResponse, error) {
	ctx, err := t.admit(ctx, "SealStoreStatus")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "SealStoreStatus"); err != nil {
		return nil, err
	}
	if t.sealStoreSvc == nil {
		return nil, &NilServiceError{Service: "SealStore"}
	}
	if t.life != nil {
		release, err := t.life.enter()
		if err != nil {
			return nil, err
		}
		defer release()
	}
	status, err := t.sealStoreSvc.Status(ctx)
	if err != nil {
		return nil, err
	}
	return &transport.SealStoreStatusResponse{
		Available:   status.Available,
		SealerID:    string(status.Strategy),
		SecretCount: status.SecretCount,
		SecretNames: status.SecretNames,
	}, nil
}

// WithSealStore injects a SealStore into the transport.
func WithSealStore(svc *seal.SealStore) Option {
	return func(t *Transport) {
		t.sealStoreSvc = svc
	}
}
