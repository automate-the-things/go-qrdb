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
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// bigUserID is above 2^53, so a JavaScript number would round it.
const bigUserID uint64 = 18446744073709551615

// stubAuthFactors records the requests the binding sends and answers each
// call with a canned response or err.
type stubAuthFactors struct {
	err     error
	add     *transport.AuthFactorAddRequest
	list    *transport.AuthFactorListRequest
	get     *transport.AuthFactorGetRequest
	remove  *transport.AuthFactorRemoveRequest
	rotate  *transport.AuthFactorRotateRequest
	relabel *transport.AuthFactorRelabelRequest
}

func stubRecord(id string) transport.AuthFactorRecord {
	return transport.AuthFactorRecord{ID: id, UserID: bigUserID, Type: "mtls", Label: "laptop", Credential: []byte{1, 2}}
}

func (s *stubAuthFactors) AddAuthFactor(_ context.Context, req *transport.AuthFactorAddRequest) (*transport.AuthFactorAddResponse, error) {
	s.add = req
	if s.err != nil {
		return nil, s.err
	}
	return &transport.AuthFactorAddResponse{Factor: stubRecord("f-new"), FactorSetVersion: 7}, nil
}

func (s *stubAuthFactors) ListAuthFactors(_ context.Context, req *transport.AuthFactorListRequest) (*transport.AuthFactorListResponse, error) {
	s.list = req
	if s.err != nil {
		return nil, s.err
	}
	return &transport.AuthFactorListResponse{Factors: []transport.AuthFactorRecord{stubRecord("f-1"), stubRecord("f-2")}, Total: 2, FactorSetVersion: 3}, nil
}

func (s *stubAuthFactors) GetAuthFactor(_ context.Context, req *transport.AuthFactorGetRequest) (*transport.AuthFactorGetResponse, error) {
	s.get = req
	if s.err != nil {
		return nil, s.err
	}
	return &transport.AuthFactorGetResponse{Factor: stubRecord(req.FactorID)}, nil
}

func (s *stubAuthFactors) RemoveAuthFactor(_ context.Context, req *transport.AuthFactorRemoveRequest) (*transport.AuthFactorRemoveResponse, error) {
	s.remove = req
	if s.err != nil {
		return nil, s.err
	}
	return &transport.AuthFactorRemoveResponse{Status: "revoked"}, nil
}

func (s *stubAuthFactors) DeleteAuthFactor(context.Context, *transport.AuthFactorDeleteRequest) (*transport.AuthFactorDeleteResponse, error) {
	return nil, errors.New("the binding never hard-deletes")
}

func (s *stubAuthFactors) RotateAuthFactor(_ context.Context, req *transport.AuthFactorRotateRequest) (*transport.AuthFactorRotateResponse, error) {
	s.rotate = req
	if s.err != nil {
		return nil, s.err
	}
	return &transport.AuthFactorRotateResponse{NewFactor: stubRecord("f-rotated")}, nil
}

func (s *stubAuthFactors) RelabelAuthFactor(_ context.Context, req *transport.AuthFactorRelabelRequest) (*transport.AuthFactorRelabelResponse, error) {
	s.relabel = req
	if s.err != nil {
		return nil, s.err
	}
	rec := stubRecord(req.FactorID)
	rec.Label = req.Label
	return &transport.AuthFactorRelabelResponse{Factor: rec}, nil
}

func (s *stubAuthFactors) LoginAuthFactor(context.Context, *transport.AuthFactorLoginRequest) (*transport.AuthFactorLoginResponse, error) {
	return nil, errors.New("the binding never logs in")
}

func stubAuthFactorBinding(t *testing.T, stub *stubAuthFactors) *AuthFactorBinding {
	t.Helper()
	b := NewAuthFactorBinding(testLogger(t), NewConnectionBinding(testLogger(t)))
	b.client = func() (transport.UserAuthFactorClient, error) { return stub, nil }
	return b
}

func TestAuthFactorBinding_CallsTheClient(t *testing.T) {
	t.Parallel()
	stub := &stubAuthFactors{}
	b := stubAuthFactorBinding(t, stub)

	add := &DesktopAuthFactorAdd{UserID: bigUserID}
	add.Type = "fido2"
	add.Credential = []byte{9}
	added, err := b.Add(add)
	if err != nil {
		t.Fatalf("Add: %v", err)
	}
	if stub.add.UserID != bigUserID || stub.add.Type != "fido2" {
		t.Errorf("Add sent %+v, want user %d type fido2", stub.add, bigUserID)
	}
	if added.Factor.ID != "f-new" || added.Factor.UserID != bigUserID || added.FactorSetVersion != 7 {
		t.Errorf("Add returned %+v", added)
	}

	list, err := b.List("18446744073709551615")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if stub.list.UserID != bigUserID {
		t.Errorf("List asked for user %d, want %d", stub.list.UserID, bigUserID)
	}
	if len(list.Factors) != 2 || list.Total != 2 || list.FactorSetVersion != 3 || list.Factors[1].UserID != bigUserID {
		t.Errorf("List returned %+v", list)
	}

	got, err := b.Get("f-9")
	if err != nil || got.ID != "f-9" || stub.get.FactorID != "f-9" {
		t.Errorf("Get = %+v, %v", got, err)
	}

	if err := b.Remove("f-9", true); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if stub.remove.FactorID != "f-9" || !stub.remove.Force {
		t.Errorf("Remove sent %+v, want f-9 with force", stub.remove)
	}

	rot := &DesktopAuthFactorRotate{OldFactorID: "f-1", NewFactor: DesktopAuthFactorAdd{UserID: bigUserID}}
	rot.NewFactor.Type = "mtls"
	rotated, err := b.Rotate(rot)
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if stub.rotate.OldFactorID != "f-1" || stub.rotate.NewFactor.UserID != bigUserID || stub.rotate.NewFactor.Type != "mtls" {
		t.Errorf("Rotate sent %+v", stub.rotate)
	}
	if rotated.ID != "f-rotated" {
		t.Errorf("Rotate returned %+v", rotated)
	}

	relabeled, err := b.Relabel("f-2", "desk key")
	if err != nil {
		t.Fatalf("Relabel: %v", err)
	}
	if stub.relabel.FactorID != "f-2" || relabeled.Label != "desk key" {
		t.Errorf("Relabel sent %+v, returned %+v", stub.relabel, relabeled)
	}
}

func TestAuthFactorBinding_RefusesABadUserID(t *testing.T) {
	t.Parallel()
	stub := &stubAuthFactors{}
	b := stubAuthFactorBinding(t, stub)
	_, err := b.List("not-a-number")
	var bad *InvalidUserIDError
	if !errors.As(err, &bad) {
		t.Fatalf("List(not-a-number) err = %v, want *InvalidUserIDError", err)
	}
	if stub.list != nil {
		t.Error("List called the client with a bad user id")
	}
}

func TestAuthFactorBinding_ReturnsClientErrors(t *testing.T) {
	t.Parallel()
	want := errors.New("factor condition failed")
	b := stubAuthFactorBinding(t, &stubAuthFactors{err: want})
	if _, err := b.Add(&DesktopAuthFactorAdd{}); !errors.Is(err, want) {
		t.Errorf("Add err = %v", err)
	}
	if _, err := b.List("1"); !errors.Is(err, want) {
		t.Errorf("List err = %v", err)
	}
	if _, err := b.Get("f"); !errors.Is(err, want) {
		t.Errorf("Get err = %v", err)
	}
	if err := b.Remove("f", false); !errors.Is(err, want) {
		t.Errorf("Remove err = %v", err)
	}
	if _, err := b.Rotate(&DesktopAuthFactorRotate{}); !errors.Is(err, want) {
		t.Errorf("Rotate err = %v", err)
	}
	if _, err := b.Relabel("f", "x"); !errors.Is(err, want) {
		t.Errorf("Relabel err = %v", err)
	}
}

func TestAuthFactorBinding_NotConnected(t *testing.T) {
	t.Parallel()
	b := NewAuthFactorBinding(testLogger(t), NewConnectionBinding(testLogger(t)))
	if _, err := b.List("1"); err == nil {
		t.Error("List without a connection succeeded")
	}
	if err := b.Remove("f", false); err == nil {
		t.Error("Remove without a connection succeeded")
	}
}

// The frontend reads and writes user_id as a decimal string; a JSON number
// above 2^53 would lose digits in JavaScript.
func TestAuthFactorBinding_UserIDTravelsAsString(t *testing.T) {
	t.Parallel()
	out, err := json.Marshal(desktopAuthFactor(stubRecord("f-1")))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `"user_id":"18446744073709551615"`) {
		t.Errorf("factor JSON = %s, want user_id as a string", out)
	}

	var add DesktopAuthFactorAdd
	if err := json.Unmarshal([]byte(`{"user_id":"18446744073709551615","type":"piv","credential":"AQI="}`), &add); err != nil {
		t.Fatal(err)
	}
	req := add.request()
	if req.UserID != bigUserID || req.Type != "piv" || len(req.Credential) != 2 {
		t.Errorf("add request = %+v", req)
	}

	var rot DesktopAuthFactorRotate
	if err := json.Unmarshal([]byte(`{"old_factor_id":"f-1","new_factor":{"type":"mtls","credential":"AQI="}}`), &rot); err != nil {
		t.Fatal(err)
	}
	if rot.OldFactorID != "f-1" || rot.NewFactor.request().UserID != 0 {
		t.Errorf("rotate request = %+v", rot)
	}
}

func TestAuthFactorBinding_SurfaceMatchesTypeScriptSDK(t *testing.T) {
	t.Parallel()
	src, err := os.ReadFile(filepath.Join("..", "..", "sdk", "typescript", "src", "wails.ts"))
	if err != nil {
		t.Fatalf("read wails.ts: %v", err)
	}
	text := string(src)
	const anchor = "getBindings().main.AuthFactorBinding)"
	start := strings.Index(text, anchor)
	if start < 0 {
		t.Fatalf("wails.ts no longer wraps main.AuthFactorBinding (%q not found)", anchor)
	}
	block := text[start:]
	if end := strings.Index(block, "/** @inheritdoc */"); end > 0 {
		block = block[:end]
	}

	call := regexp.MustCompile(`\bb\.([A-Z]\w*)\(([^()]*(?:\([^()]*\)[^()]*)*)\)`)
	calls := map[string]int{}
	for _, m := range call.FindAllStringSubmatch(block, -1) {
		args := strings.TrimSpace(m[2])
		n := 0
		if args != "" {
			n = len(strings.Split(args, ","))
		}
		calls[m[1]] = n
	}

	typ := reflect.TypeOf(&AuthFactorBinding{})
	want := []string{"Add", "Get", "List", "Relabel", "Remove", "Rotate"}
	names := make([]string, 0, len(calls))
	for name := range calls {
		names = append(names, name)
	}
	sort.Strings(names)
	if !reflect.DeepEqual(names, want) {
		t.Errorf("wails.ts calls AuthFactorBinding.%v, want %v", names, want)
	}
	for _, name := range names {
		m, ok := typ.MethodByName(name)
		if !ok {
			t.Errorf("wails.ts calls AuthFactorBinding.%s, which the Go AuthFactorBinding does not export", name)
			continue
		}
		if got, want := m.Type.NumIn()-1, calls[name]; got != want {
			t.Errorf("AuthFactorBinding.%s takes %d arguments; wails.ts passes %d", name, got, want)
		}
	}
}
