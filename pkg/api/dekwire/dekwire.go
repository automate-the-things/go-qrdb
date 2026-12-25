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

// Package dekwire converts tenant DEK keyring results to their transport
// wire shapes. It is the one conversion every transport shares, so they
// cannot drift apart. Error classification is not here: keyring errors are
// rows in pkg/api/errclass, like every other condition.
package dekwire

import (
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Status converts keyring status to its wire form. Versions is never nil, so
// a tenant with no keyring encodes as an empty list rather than null. The
// named-key fields are copied as they are: empty and nil for the default
// keyring, so its JSON carries none of them.
func Status(st *dek.Status) *transport.TenantDEKStatusResponse {
	out := &transport.TenantDEKStatusResponse{
		TenantID:       st.TenantID,
		Algorithm:      st.Algorithm,
		CurrentVersion: st.Current,
		Versions:       make([]transport.TenantDEKVersion, 0, len(st.Versions)),
		KeyName:        st.KeyName,
		DisabledAt:     st.DisabledAt,
		DestroyedAt:    st.DestroyedAt,
	}
	for _, v := range st.Versions {
		out.Versions = append(out.Versions, transport.TenantDEKVersion{
			Version:    v.Version,
			CreatedAt:  v.CreatedAt,
			RetiredAt:  v.RetiredAt,
			ProviderID: v.ProviderID,
			KeyRef:     v.KeyRef,
		})
	}
	return out
}

// StatusProto converts keyring status to its protobuf form, used by gRPC,
// Unix and QUIC.
func StatusProto(st *dek.Status) *pb.TenantDEKStatusResponse {
	out := &pb.TenantDEKStatusResponse{
		TenantId:       st.TenantID,
		Algorithm:      st.Algorithm,
		CurrentVersion: st.Current,
		Versions:       make([]*pb.TenantDEKVersion, 0, len(st.Versions)),
		KeyName:        st.KeyName,
	}
	if st.DisabledAt != nil {
		out.DisabledAtUnix = st.DisabledAt.Unix()
	}
	if st.DestroyedAt != nil {
		out.DestroyedAtUnix = st.DestroyedAt.Unix()
	}
	for _, v := range st.Versions {
		pv := &pb.TenantDEKVersion{
			Version:       v.Version,
			CreatedAtUnix: v.CreatedAt.Unix(),
			ProviderId:    v.ProviderID,
			KeyRef:        v.KeyRef,
		}
		if v.RetiredAt != nil {
			pv.RetiredAtUnix = v.RetiredAt.Unix()
		}
		out.Versions = append(out.Versions, pv)
	}
	return out
}

// KeyInfoOf summarises a named key's status as the key it describes: its
// first version's creation time, and the KEK of its current version.
func KeyInfoOf(st *dek.Status) dek.KeyInfo {
	ki := dek.KeyInfo{
		TenantID:    st.TenantID,
		Name:        st.KeyName,
		Algorithm:   st.Algorithm,
		Current:     st.Current,
		DisabledAt:  st.DisabledAt,
		DestroyedAt: st.DestroyedAt,
	}
	for _, v := range st.Versions {
		if v.Version == 1 {
			ki.CreatedAt = v.CreatedAt
		}
		if v.Version == st.Current {
			ki.ProviderID = v.ProviderID
			ki.KeyRef = v.KeyRef
		}
	}
	return ki
}

// Key converts a named key's description to its wire form.
func Key(ki dek.KeyInfo) transport.TenantDEKKey {
	return transport.TenantDEKKey{
		TenantID:       ki.TenantID,
		Name:           ki.Name,
		Algorithm:      ki.Algorithm,
		CurrentVersion: ki.Current,
		CreatedAt:      ki.CreatedAt,
		DisabledAt:     ki.DisabledAt,
		DestroyedAt:    ki.DestroyedAt,
		ProviderID:     ki.ProviderID,
		KeyRef:         ki.KeyRef,
	}
}

// KeyProto converts a named key's description to its protobuf form, used by
// gRPC, Unix and QUIC.
func KeyProto(ki dek.KeyInfo) *pb.TenantDEKKey {
	out := &pb.TenantDEKKey{
		TenantId:       ki.TenantID,
		Name:           ki.Name,
		Algorithm:      ki.Algorithm,
		CurrentVersion: ki.Current,
		ProviderId:     ki.ProviderID,
		KeyRef:         ki.KeyRef,
	}
	if !ki.CreatedAt.IsZero() {
		out.CreatedAtUnix = ki.CreatedAt.Unix()
	}
	if ki.DisabledAt != nil {
		out.DisabledAtUnix = ki.DisabledAt.Unix()
	}
	if ki.DestroyedAt != nil {
		out.DestroyedAtUnix = ki.DestroyedAt.Unix()
	}
	return out
}

// ListKeys converts a named-key listing to its wire form. Keys is never nil,
// so a tenant with no named key encodes as an empty list rather than null.
func ListKeys(keys []dek.KeyInfo) *transport.TenantDEKListKeysResponse {
	out := &transport.TenantDEKListKeysResponse{
		Keys: make([]transport.TenantDEKKey, 0, len(keys)),
	}
	for _, ki := range keys {
		out.Keys = append(out.Keys, Key(ki))
	}
	return out
}

// ListKeysProto converts a named-key listing to its protobuf form.
func ListKeysProto(keys []dek.KeyInfo) *pb.TenantDEKListKeysResponse {
	out := &pb.TenantDEKListKeysResponse{
		Keys: make([]*pb.TenantDEKKey, 0, len(keys)),
	}
	for _, ki := range keys {
		out.Keys = append(out.Keys, KeyProto(ki))
	}
	return out
}

// Encrypt converts an Encrypt result to its wire form.
func Encrypt(s *dek.Sealed) *transport.TenantDEKEncryptResponse {
	return &transport.TenantDEKEncryptResponse{Ciphertext: s.Ciphertext, Version: s.Version}
}

// Decrypt converts a Decrypt result to its wire form.
func Decrypt(o *dek.Opened) *transport.TenantDEKDecryptResponse {
	return &transport.TenantDEKDecryptResponse{Plaintext: o.Plaintext, Version: o.Version}
}

// Rewrap converts a Rewrap result to its wire form.
func Rewrap(r *dek.Rewrapped) *transport.TenantDEKRewrapResponse {
	return &transport.TenantDEKRewrapResponse{
		Ciphertext:  r.Ciphertext,
		FromVersion: r.FromVersion,
		ToVersion:   r.ToVersion,
	}
}
