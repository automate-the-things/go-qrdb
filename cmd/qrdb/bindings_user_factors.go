// Copyright (c) 2025 Jeremy Hahn
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"context"
	"strconv"
	"time"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// UserFactorBinding exposes a user's sign-in factors to the desktop GUI over
// cl.UserAuthFactors(), the operations the REST client reaches through
// /v1/users/factors.
//
// User ids cross the IPC boundary as decimal strings in both directions: a
// uint64 above 2^53-1 would otherwise be rounded to another user by the
// JavaScript side's JSON numbers.
type UserFactorBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewUserFactorBinding creates a UserFactorBinding.
func NewUserFactorBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *UserFactorBinding {
	return &UserFactorBinding{logger: log, conn: conn}
}

// UserFactorRecord is transport.AuthFactorRecord with the user id as a
// decimal string. Credential and SPKICredential are base64 on the wire, as
// over REST.
type UserFactorRecord struct {
	ID             string            `json:"id"`
	UserID         string            `json:"user_id"`
	Type           string            `json:"type"`
	Label          string            `json:"label,omitempty"`
	Credential     []byte            `json:"credential"`
	SPKICredential []byte            `json:"spki_credential,omitempty"`
	Metadata       map[string]string `json:"metadata,omitempty"`
	RegisteredAt   time.Time         `json:"registered_at"`
	LastUsedAt     *time.Time        `json:"last_used_at,omitempty"`
	RevokedAt      *time.Time        `json:"revoked_at,omitempty"`
	CreatedBy      string            `json:"created_by,omitempty"`
}

// UserFactorList is one user's factors and factor-set version.
type UserFactorList struct {
	Factors          []UserFactorRecord `json:"factors"`
	Total            int                `json:"total"`
	FactorSetVersion uint64             `json:"factor_set_version"`
}

// UserFactorAddResult is the stored factor of an add and the factor-set
// version a conditional add committed (zero otherwise).
type UserFactorAddResult struct {
	Factor           UserFactorRecord `json:"factor"`
	FactorSetVersion uint64           `json:"factor_set_version,omitempty"`
}

// UserFactorAddInput is transport.AuthFactorAddRequest with the user id as a
// decimal string.
type UserFactorAddInput struct {
	UserID                   string            `json:"user_id"`
	Type                     string            `json:"type"`
	Label                    string            `json:"label,omitempty"`
	Credential               []byte            `json:"credential"`
	SPKICredential           []byte            `json:"spki_credential,omitempty"`
	Metadata                 map[string]string `json:"metadata,omitempty"`
	CreatedBy                string            `json:"created_by,omitempty"`
	IfNoActiveType           bool              `json:"if_no_active_type,omitempty"`
	ExpectedFactorSetVersion *uint64           `json:"expected_factor_set_version,omitempty"`
}

func (in UserFactorAddInput) request() (*transport.AuthFactorAddRequest, error) {
	uid, err := parseUserID(in.UserID)
	if err != nil {
		return nil, err
	}
	return &transport.AuthFactorAddRequest{
		UserID:                   uid,
		Type:                     in.Type,
		Label:                    in.Label,
		Credential:               in.Credential,
		SPKICredential:           in.SPKICredential,
		Metadata:                 in.Metadata,
		CreatedBy:                in.CreatedBy,
		IfNoActiveType:           in.IfNoActiveType,
		ExpectedFactorSetVersion: in.ExpectedFactorSetVersion,
	}, nil
}

func userFactorRecord(r transport.AuthFactorRecord) UserFactorRecord {
	return UserFactorRecord{
		ID:             r.ID,
		UserID:         strconv.FormatUint(r.UserID, 10),
		Type:           r.Type,
		Label:          r.Label,
		Credential:     r.Credential,
		SPKICredential: r.SPKICredential,
		Metadata:       r.Metadata,
		RegisteredAt:   r.RegisteredAt,
		LastUsedAt:     r.LastUsedAt,
		RevokedAt:      r.RevokedAt,
		CreatedBy:      r.CreatedBy,
	}
}

// List returns every factor (active and revoked) of the user userID.
func (b *UserFactorBinding) List(userID string) (*UserFactorList, error) {
	b.logger.Debug("List called", "user", userID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("List failed", "error", err)
		return nil, err
	}
	uid, err := parseUserID(userID)
	if err != nil {
		b.logger.Error("List failed", "user", userID, "error", err)
		return nil, err
	}
	resp, err := cl.UserAuthFactors().ListAuthFactors(context.Background(), &transport.AuthFactorListRequest{UserID: uid})
	if err != nil {
		b.logger.Error("List failed", "user", userID, "error", err)
		return nil, err
	}
	out := &UserFactorList{Factors: make([]UserFactorRecord, 0, len(resp.Factors)), Total: resp.Total, FactorSetVersion: resp.FactorSetVersion}
	for _, f := range resp.Factors {
		out.Factors = append(out.Factors, userFactorRecord(f))
	}
	b.logger.Debug("List completed", "user", userID, "count", len(out.Factors))
	return out, nil
}

// Get returns one factor by id.
func (b *UserFactorBinding) Get(factorID string) (*UserFactorRecord, error) {
	b.logger.Debug("Get called", "factor", factorID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Get failed", "error", err)
		return nil, err
	}
	resp, err := cl.UserAuthFactors().GetAuthFactor(context.Background(), &transport.AuthFactorGetRequest{FactorID: factorID})
	if err != nil {
		b.logger.Error("Get failed", "factor", factorID, "error", err)
		return nil, err
	}
	rec := userFactorRecord(resp.Factor)
	b.logger.Debug("Get completed", "factor", factorID)
	return &rec, nil
}

// Add stores a new factor for in.UserID.
func (b *UserFactorBinding) Add(in UserFactorAddInput) (*UserFactorAddResult, error) {
	b.logger.Debug("Add called", "user", in.UserID, "type", in.Type)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Add failed", "error", err)
		return nil, err
	}
	req, err := in.request()
	if err != nil {
		b.logger.Error("Add failed", "user", in.UserID, "error", err)
		return nil, err
	}
	resp, err := cl.UserAuthFactors().AddAuthFactor(context.Background(), req)
	if err != nil {
		b.logger.Error("Add failed", "user", in.UserID, "error", err)
		return nil, err
	}
	b.logger.Debug("Add completed", "user", in.UserID, "factor", resp.Factor.ID)
	return &UserFactorAddResult{Factor: userFactorRecord(resp.Factor), FactorSetVersion: resp.FactorSetVersion}, nil
}

// SetLabel renames a factor and returns it.
func (b *UserFactorBinding) SetLabel(factorID, label string) (*UserFactorRecord, error) {
	b.logger.Debug("SetLabel called", "factor", factorID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("SetLabel failed", "error", err)
		return nil, err
	}
	resp, err := cl.UserAuthFactors().RelabelAuthFactor(context.Background(), &transport.AuthFactorRelabelRequest{FactorID: factorID, Label: label})
	if err != nil {
		b.logger.Error("SetLabel failed", "factor", factorID, "error", err)
		return nil, err
	}
	rec := userFactorRecord(resp.Factor)
	b.logger.Debug("SetLabel completed", "factor", factorID)
	return &rec, nil
}

// Revoke soft-deletes a factor. force removes the user's last active factor
// too, leaving the user inactive.
func (b *UserFactorBinding) Revoke(factorID string, force bool) error {
	b.logger.Debug("Revoke called", "factor", factorID, "force", force)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Revoke failed", "error", err)
		return err
	}
	if _, err := cl.UserAuthFactors().RemoveAuthFactor(context.Background(), &transport.AuthFactorRemoveRequest{FactorID: factorID, Force: force}); err != nil {
		b.logger.Error("Revoke failed", "factor", factorID, "error", err)
		return err
	}
	b.logger.Debug("Revoke completed", "factor", factorID)
	return nil
}

// Delete hard-deletes a factor and frees its credential; force works as for
// Revoke.
func (b *UserFactorBinding) Delete(factorID string, force bool) error {
	b.logger.Debug("Delete called", "factor", factorID, "force", force)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Delete failed", "error", err)
		return err
	}
	if _, err := cl.UserAuthFactors().DeleteAuthFactor(context.Background(), &transport.AuthFactorDeleteRequest{FactorID: factorID, Force: force}); err != nil {
		b.logger.Error("Delete failed", "factor", factorID, "error", err)
		return err
	}
	b.logger.Debug("Delete completed", "factor", factorID)
	return nil
}

// Rotate atomically adds newFactor and revokes oldFactorID, returning the new
// factor.
func (b *UserFactorBinding) Rotate(oldFactorID string, newFactor UserFactorAddInput) (*UserFactorRecord, error) {
	b.logger.Debug("Rotate called", "factor", oldFactorID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Rotate failed", "error", err)
		return nil, err
	}
	req, err := newFactor.request()
	if err != nil {
		b.logger.Error("Rotate failed", "factor", oldFactorID, "error", err)
		return nil, err
	}
	resp, err := cl.UserAuthFactors().RotateAuthFactor(context.Background(), &transport.AuthFactorRotateRequest{OldFactorID: oldFactorID, NewFactor: *req})
	if err != nil {
		b.logger.Error("Rotate failed", "factor", oldFactorID, "error", err)
		return nil, err
	}
	rec := userFactorRecord(resp.NewFactor)
	b.logger.Debug("Rotate completed", "old", oldFactorID, "new", rec.ID)
	return &rec, nil
}
