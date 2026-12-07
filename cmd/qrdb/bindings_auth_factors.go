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

package main

import (
	"context"
	"errors"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ErrAuthFactorsUnsupported is returned when the connected client's transport
// serves no user auth-factor operations.
var ErrAuthFactorsUnsupported = errors.New("the connected server does not serve user auth factors over this transport; connect over REST or gRPC")

// DesktopAuthFactor is transport.AuthFactorRecord as the desktop frontend
// reads it: user_id travels as a decimal string, because a Snowflake above
// 2^53 does not fit a JavaScript number. The outer UserID shadows the
// embedded one in JSON.
type DesktopAuthFactor struct {
	transport.AuthFactorRecord
	UserID uint64 `json:"user_id,string"`
}

// DesktopAuthFactorAdd is transport.AuthFactorAddRequest with user_id as a
// decimal string.
type DesktopAuthFactorAdd struct {
	transport.AuthFactorAddRequest
	UserID uint64 `json:"user_id,string,omitempty"`
}

// DesktopAuthFactorAddResult is transport.AuthFactorAddResponse for the
// frontend.
type DesktopAuthFactorAddResult struct {
	Factor           DesktopAuthFactor `json:"factor"`
	FactorSetVersion uint64            `json:"factor_set_version,omitempty"`
}

// DesktopAuthFactorList is transport.AuthFactorListResponse for the frontend.
type DesktopAuthFactorList struct {
	Factors          []DesktopAuthFactor `json:"factors"`
	Total            int                 `json:"total"`
	FactorSetVersion uint64              `json:"factor_set_version"`
}

// DesktopAuthFactorRotate is transport.AuthFactorRotateRequest for the
// frontend. A zero new_factor user_id inherits the old factor's user.
type DesktopAuthFactorRotate struct {
	OldFactorID string               `json:"old_factor_id"`
	NewFactor   DesktopAuthFactorAdd `json:"new_factor"`
}

func desktopAuthFactor(r transport.AuthFactorRecord) DesktopAuthFactor {
	return DesktopAuthFactor{AuthFactorRecord: r, UserID: r.UserID}
}

func (a *DesktopAuthFactorAdd) request() *transport.AuthFactorAddRequest {
	req := a.AuthFactorAddRequest
	req.UserID = a.UserID
	return &req
}

// AuthFactorBinding exposes a user's authentication factors (the connected
// client's UserAuthFactorClient) to the desktop frontend: add, list, get,
// remove (revoke), rotate and relabel. Hard delete and factor login are not
// bound; the UI does not offer them.
type AuthFactorBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
	// client resolves the UserAuthFactorClient of the current connection;
	// tests replace it with a stub.
	client func() (transport.UserAuthFactorClient, error)
}

// NewAuthFactorBinding creates an AuthFactorBinding over the shared connection.
func NewAuthFactorBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *AuthFactorBinding {
	b := &AuthFactorBinding{logger: log, conn: conn}
	b.client = b.connectedFactors
	return b
}

// connectedFactors returns the UserAuthFactorClient of the connected client.
func (b *AuthFactorBinding) connectedFactors() (transport.UserAuthFactorClient, error) {
	cl, err := b.conn.loadClient()
	if err != nil {
		return nil, err
	}
	fc := cl.UserAuthFactors()
	if fc == nil {
		return nil, ErrAuthFactorsUnsupported
	}
	return fc, nil
}

// factors resolves the UserAuthFactorClient, logging a failure under op.
func (b *AuthFactorBinding) factors(op string) (transport.UserAuthFactorClient, error) {
	b.logger.Debug(op + " called")
	fc, err := b.client()
	if err != nil {
		b.logger.Error(op+" failed", "error", err)
		return nil, err
	}
	return fc, nil
}

// done logs the outcome of op and returns err unchanged.
func (b *AuthFactorBinding) done(op string, err error) error {
	if err != nil {
		b.logger.Error(op+" failed", "error", err)
		return err
	}
	b.logger.Debug(op + " completed")
	return nil
}

// Add enrols a factor for the request's user.
func (b *AuthFactorBinding) Add(req *DesktopAuthFactorAdd) (*DesktopAuthFactorAddResult, error) {
	fc, err := b.factors("Add")
	if err != nil {
		return nil, err
	}
	if req == nil {
		req = &DesktopAuthFactorAdd{}
	}
	resp, err := fc.AddAuthFactor(context.Background(), req.request())
	if doneErr := b.done("Add", err); doneErr != nil {
		return nil, doneErr
	}
	return &DesktopAuthFactorAddResult{Factor: desktopAuthFactor(resp.Factor), FactorSetVersion: resp.FactorSetVersion}, nil
}

// List returns every factor of the user (a decimal user id), active and
// revoked, with the factor-set version. A user id that is not a decimal
// uint64 is refused with *InvalidUserIDError before the client is called.
func (b *AuthFactorBinding) List(userID string) (*DesktopAuthFactorList, error) {
	fc, err := b.factors("List")
	if err != nil {
		return nil, err
	}
	uid, err := parseUserID(userID)
	if err != nil {
		return nil, b.done("List", err)
	}
	resp, err := fc.ListAuthFactors(context.Background(), &transport.AuthFactorListRequest{UserID: uid})
	if doneErr := b.done("List", err); doneErr != nil {
		return nil, doneErr
	}
	out := &DesktopAuthFactorList{Factors: make([]DesktopAuthFactor, 0, len(resp.Factors)), Total: resp.Total, FactorSetVersion: resp.FactorSetVersion}
	for _, f := range resp.Factors {
		out.Factors = append(out.Factors, desktopAuthFactor(f))
	}
	return out, nil
}

// Get returns one factor by ID.
func (b *AuthFactorBinding) Get(factorID string) (*DesktopAuthFactor, error) {
	fc, err := b.factors("Get")
	if err != nil {
		return nil, err
	}
	resp, err := fc.GetAuthFactor(context.Background(), &transport.AuthFactorGetRequest{FactorID: factorID})
	if doneErr := b.done("Get", err); doneErr != nil {
		return nil, doneErr
	}
	f := desktopAuthFactor(resp.Factor)
	return &f, nil
}

// Remove revokes a factor. The server refuses the user's last active factor
// unless force is set.
func (b *AuthFactorBinding) Remove(factorID string, force bool) error {
	fc, err := b.factors("Remove")
	if err != nil {
		return err
	}
	_, err = fc.RemoveAuthFactor(context.Background(), &transport.AuthFactorRemoveRequest{FactorID: factorID, Force: force})
	return b.done("Remove", err)
}

// Rotate revokes a factor and enrols its replacement, returning the
// replacement.
func (b *AuthFactorBinding) Rotate(req *DesktopAuthFactorRotate) (*DesktopAuthFactor, error) {
	fc, err := b.factors("Rotate")
	if err != nil {
		return nil, err
	}
	if req == nil {
		req = &DesktopAuthFactorRotate{}
	}
	resp, err := fc.RotateAuthFactor(context.Background(), &transport.AuthFactorRotateRequest{
		OldFactorID: req.OldFactorID,
		NewFactor:   *req.NewFactor.request(),
	})
	if doneErr := b.done("Rotate", err); doneErr != nil {
		return nil, doneErr
	}
	f := desktopAuthFactor(resp.NewFactor)
	return &f, nil
}

// Relabel renames a factor, returning the updated record.
func (b *AuthFactorBinding) Relabel(factorID, label string) (*DesktopAuthFactor, error) {
	fc, err := b.factors("Relabel")
	if err != nil {
		return nil, err
	}
	resp, err := fc.RelabelAuthFactor(context.Background(), &transport.AuthFactorRelabelRequest{FactorID: factorID, Label: label})
	if doneErr := b.done("Relabel", err); doneErr != nil {
		return nil, doneErr
	}
	f := desktopAuthFactor(resp.Factor)
	return &f, nil
}
