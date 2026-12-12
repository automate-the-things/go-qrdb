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

package protocol

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

func TestVerifiableLogCreateSealedKey_RoundTrip(t *testing.T) {
	desc := vlog.Descriptor{Origin: "db.example.com/ledger", Hash: vlog.HashSHA256}
	key := vlog.SigningKey{Version: 3, PKCS8: []byte("sealed-pkcs8")}
	cmd, err := EncodeVerifiableLogCreateSealedKey(testLogID, desc, key)
	if err != nil {
		t.Fatalf("EncodeVerifiableLogCreateSealedKey: %v", err)
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeCreateSealedKey)
	id, gotDesc, gotKey, err := DecodeVerifiableLogCreate(tenantID, body)
	if err != nil {
		t.Fatalf("DecodeVerifiableLogCreate: %v", err)
	}
	if id != testLogID || gotDesc.Origin != desc.Origin {
		t.Fatalf("decoded id %+v desc %+v", id, gotDesc)
	}
	if gotKey == nil || gotKey.Version != 3 || !bytes.Equal(gotKey.PKCS8, key.PKCS8) {
		t.Fatalf("decoded key = %+v", gotKey)
	}
}

func TestVerifiableLogRotateSealedKey_RoundTrip(t *testing.T) {
	next := vlog.HeadKey{Version: 2, Ref: "2"}
	record := vlog.SigningKey{Version: 2, PKCS8: []byte("sealed")}
	cmd, err := EncodeVerifiableLogRotateSealedKey(testLogID, next, record)
	if err != nil {
		t.Fatalf("EncodeVerifiableLogRotateSealedKey: %v", err)
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeRotateSealedKey)
	id, gotNext, gotRecord, err := DecodeVerifiableLogRotateKey(tenantID, body)
	if err != nil {
		t.Fatalf("DecodeVerifiableLogRotateKey: %v", err)
	}
	if id != testLogID || gotNext.Version != 2 || gotNext.Ref != "2" {
		t.Fatalf("decoded id %+v next %+v", id, gotNext)
	}
	if gotRecord == nil || gotRecord.Version != 2 || !bytes.Equal(gotRecord.PKCS8, record.PKCS8) {
		t.Fatalf("decoded record = %+v", gotRecord)
	}
}

func TestVerifiableLogSealedKey_EmptyKeyRefused(t *testing.T) {
	desc := vlog.Descriptor{Origin: "o", Hash: vlog.HashSHA256}
	for name, key := range map[string]vlog.SigningKey{
		"no version": {PKCS8: []byte("pk")},
		"no bytes":   {Version: 1},
	} {
		t.Run(name, func(t *testing.T) {
			var ice *InvalidCommandError
			if _, err := EncodeVerifiableLogCreateSealedKey(testLogID, desc, key); !errors.As(err, &ice) {
				t.Fatalf("create: err = %v, want *InvalidCommandError", err)
			}
			if _, err := EncodeVerifiableLogRotateSealedKey(testLogID, vlog.HeadKey{Version: 2, Ref: "2"}, key); !errors.As(err, &ice) {
				t.Fatalf("rotate: err = %v, want *InvalidCommandError", err)
			}
		})
	}
}

func TestVerifiableLogAuditAppendOnce_RoundTrip(t *testing.T) {
	cmd, err := EncodeVerifiableLogAuditAppendOnce(testLogID, "event-id-1", []byte(`{"e":1}`))
	if err != nil {
		t.Fatalf("EncodeVerifiableLogAuditAppendOnce: %v", err)
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeAuditAppendOnce)
	id, attr, entry, err := DecodeVerifiableLogAuditAppendOnce(tenantID, body)
	if err != nil {
		t.Fatalf("DecodeVerifiableLogAuditAppendOnce: %v", err)
	}
	if id != testLogID || attr != "event-id-1" || string(entry) != `{"e":1}` {
		t.Fatalf("decoded %+v %q %q", id, attr, entry)
	}
}

func TestVerifiableLogAuditAppendOnce_DecodeRefusesWrongShape(t *testing.T) {
	var ice *InvalidCommandError
	one, err := EncodeVerifiableLogAuditAppend(testLogID, [][]byte{[]byte("only")})
	if err != nil {
		t.Fatal(err)
	}
	tenantID, body := splitVerifiableLog(t, one, VerifiableLogSubtypeAuditAppend)
	if _, _, _, err := DecodeVerifiableLogAuditAppendOnce(tenantID, body); !errors.As(err, &ice) {
		t.Fatalf("one entry: err = %v, want *InvalidCommandError", err)
	}
	if _, _, _, err := DecodeVerifiableLogAuditAppendOnce(tenantID, nil); !errors.As(err, &ice) {
		t.Fatalf("empty body: err = %v, want *InvalidCommandError", err)
	}
}
