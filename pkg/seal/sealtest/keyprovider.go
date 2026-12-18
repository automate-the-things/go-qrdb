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

package sealtest

import (
	"context"
	"errors"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ErrKeyProviderDown is the failure a KeyProvider taken down (TakeDown)
// reports inside its *seal.BarrierKeyUnavailableError.
var ErrKeyProviderDown = errors.New("sealtest: key provider is down")

// keyRelease is what a KeyProvider answers a request with a key reference.
type keyRelease int

const (
	releaseAllowed keyRelease = iota
	releaseRefused
	releaseDown
)

// KeyProvider is a seal.BarrierKeyProvider whose release a test controls, as
// an attested key release (go-xkms) is controlled by its appraisal: after
// Allow it releases the key, after Refuse it answers
// *seal.BarrierKeyRefusedError, and after TakeDown it answers
// *seal.BarrierKeyUnavailableError. A new KeyProvider allows.
//
// For a request with a key reference it releases a DeviceStrategy under the
// requested strategy ID: a protected strategy (seal.ProtectedSealingStrategy)
// that needs no credential. Every barrier, node and key reference has its own,
// and the same one every time, so a node that asks again after a restart opens
// the key it sealed and two nodes never share a key. A request without a key
// reference is a strategy chosen by name and is answered by the default
// provider (seal.NewBarrierKeyProvider(nil)), whatever the release state.
//
// It records every request. Safe for concurrent use.
type KeyProvider struct {
	fallback seal.BarrierKeyProvider

	mu       sync.Mutex
	release  keyRelease
	reason   string
	custody  seal.Custody
	keys     map[seal.BarrierKeyRequest]*DeviceStrategy
	requests []seal.BarrierKeyRequest
}

var _ seal.BarrierKeyProvider = (*KeyProvider)(nil)

// NewKeyProvider returns a KeyProvider that allows and declares owner custody
// (a key the owner controls).
func NewKeyProvider() *KeyProvider {
	return &KeyProvider{
		fallback: seal.NewBarrierKeyProvider(nil),
		custody:  seal.CustodyOwner,
		keys:     make(map[seal.BarrierKeyRequest]*DeviceStrategy),
	}
}

// Allow makes later requests release the key.
func (p *KeyProvider) Allow() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.release, p.reason = releaseAllowed, ""
}

// Refuse makes later requests refused, with reason as the provider's own
// detail (seal.BarrierKeyRefusedError.Reason).
func (p *KeyProvider) Refuse(reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.release, p.reason = releaseRefused, reason
}

// TakeDown makes later requests fail as an unreachable provider does.
func (p *KeyProvider) TakeDown() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.release, p.reason = releaseDown, ""
}

// SetCustody sets the custody later releases declare.
func (p *KeyProvider) SetCustody(c seal.Custody) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.custody = c
}

// Requests returns a copy of every request answered so far, in order.
func (p *KeyProvider) Requests() []seal.BarrierKeyRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]seal.BarrierKeyRequest(nil), p.requests...)
}

// Device returns the DeviceStrategy released for req's barrier, node, key
// reference and strategy, whatever its epoch, or nil when none was released.
func (p *KeyProvider) Device(req seal.BarrierKeyRequest) *DeviceStrategy {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.keys[keyName(req)]
}

// BarrierStrategy implements seal.BarrierKeyProvider.
func (p *KeyProvider) BarrierStrategy(ctx context.Context, req seal.BarrierKeyRequest) (seal.BarrierKeyStrategy, error) {
	p.mu.Lock()
	p.requests = append(p.requests, req)
	if req.KeyRef == "" {
		p.mu.Unlock()
		return p.fallback.BarrierStrategy(ctx, req)
	}
	defer p.mu.Unlock()
	switch p.release {
	case releaseRefused:
		return seal.BarrierKeyStrategy{}, &seal.BarrierKeyRefusedError{Barrier: req.Barrier, Reason: p.reason}
	case releaseDown:
		return seal.BarrierKeyStrategy{}, &seal.BarrierKeyUnavailableError{Barrier: req.Barrier, Err: ErrKeyProviderDown}
	}
	name := keyName(req)
	device, ok := p.keys[name]
	if !ok {
		var err error
		if device, err = NewDeviceStrategy(req.StrategyID); err != nil {
			return seal.BarrierKeyStrategy{}, &seal.BarrierKeyUnavailableError{Barrier: req.Barrier, Err: err}
		}
		p.keys[name] = device
	}
	return seal.BarrierKeyStrategy{Strategy: device, Credential: seal.CredentialNone, Custody: p.custody}, nil
}

// keyName is the identity of one released key: req without its epoch.
func keyName(req seal.BarrierKeyRequest) seal.BarrierKeyRequest {
	req.Epoch = 0
	return req
}
