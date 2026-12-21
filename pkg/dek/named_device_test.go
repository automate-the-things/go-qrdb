// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

// This file is package dek_test because dektest imports dek.
package dek_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/dek/dektest"
)

// TestDeviceImplementsNamedProvider checks dektest.Device keeps the
// dek.NamedProvider contract the keyring keeps, so service tests that run
// against the device see the same named-key behaviour.
func TestDeviceImplementsNamedProvider(t *testing.T) {
	var p dek.NamedProvider = dektest.New()
	ctx := context.Background()
	aad := []byte("aad")

	if _, err := p.CreateKey(ctx, "acme", ""); !errors.Is(err, dek.ErrInvalidInput) {
		t.Fatalf("CreateKey of the empty name err = %v, want ErrInvalidInput", err)
	}
	if _, err := p.CreateKey(ctx, "acme", "../x"); !errors.Is(err, dek.ErrInvalidInput) {
		t.Fatalf("CreateKey of an invalid name err = %v, want ErrInvalidInput", err)
	}
	if _, err := p.KeyStatus(ctx, "acme", "orders"); !errors.Is(err, dek.ErrUnknownKey) {
		t.Fatalf("KeyStatus of an unknown name err = %v, want ErrUnknownKey", err)
	}
	for _, id := range [][2]string{{"acme", "orders"}, {"acme", "invoices"}, {"globex", "orders"}} {
		st, err := p.CreateKey(ctx, id[0], id[1])
		if err != nil || st.KeyName != id[1] || st.Current != 1 {
			t.Fatalf("CreateKey(%v) = %+v, %v", id, st, err)
		}
	}
	if _, err := p.CreateKey(ctx, "acme", "orders"); !errors.Is(err, dek.ErrKeyExists) {
		t.Fatalf("CreateKey of a taken name err = %v, want ErrKeyExists", err)
	}

	old, err := p.EncryptKey(ctx, "acme", "orders", []byte("v1"), aad)
	if err != nil {
		t.Fatalf("EncryptKey: %v", err)
	}
	for _, other := range [][2]string{{"acme", "invoices"}, {"globex", "orders"}} {
		if _, err := p.DecryptKey(ctx, other[0], other[1], old.Ciphertext, aad); !errors.Is(err, dek.ErrAuthenticationFailed) {
			t.Fatalf("acme/orders ciphertext under %v err = %v, want ErrAuthenticationFailed", other, err)
		}
	}
	if st, err := p.RotateKey(ctx, "acme", "orders"); err != nil || st.Current != 2 {
		t.Fatalf("RotateKey = %+v, %v", st, err)
	}
	if opened, err := p.DecryptKey(ctx, "acme", "orders", old.Ciphertext, aad); err != nil || string(opened.Plaintext) != "v1" || opened.Version != 1 {
		t.Fatalf("old ciphertext after rotate = %+v, %v", opened, err)
	}

	first, err := p.DisableKey(ctx, "acme", "orders")
	if err != nil || first.DisabledAt == nil {
		t.Fatalf("DisableKey = %+v, %v", first, err)
	}
	if again, err := p.DisableKey(ctx, "acme", "orders"); err != nil || !again.DisabledAt.Equal(*first.DisabledAt) {
		t.Fatalf("second DisableKey = %+v, %v; want the first timestamp", again, err)
	}
	if _, err := p.EncryptKey(ctx, "acme", "orders", []byte("x"), aad); !errors.Is(err, dek.ErrKeyDisabled) {
		t.Fatalf("EncryptKey of a disabled key err = %v, want ErrKeyDisabled", err)
	}
	if _, err := p.DecryptKey(ctx, "acme", "orders", old.Ciphertext, aad); !errors.Is(err, dek.ErrKeyDisabled) {
		t.Fatalf("DecryptKey of a disabled key err = %v, want ErrKeyDisabled", err)
	}

	if st, err := p.DestroyKey(ctx, "acme", "orders"); err != nil || st.DestroyedAt == nil {
		t.Fatalf("DestroyKey = %+v, %v", st, err)
	}
	if _, err := p.RotateKey(ctx, "acme", "orders"); !errors.Is(err, dek.ErrKeyDestroyed) {
		t.Fatalf("RotateKey of a destroyed key err = %v, want ErrKeyDestroyed", err)
	}
	if _, err := p.CreateKey(ctx, "acme", "orders"); !errors.Is(err, dek.ErrKeyExists) {
		t.Fatalf("CreateKey of a destroyed name err = %v, want ErrKeyExists", err)
	}

	keys, err := p.ListKeys(ctx, "acme")
	if err != nil {
		t.Fatalf("ListKeys: %v", err)
	}
	var names []string
	for _, ki := range keys {
		names = append(names, ki.Name)
	}
	if want := []string{"invoices", "orders"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("ListKeys names = %v, want %v", names, want)
	}
	if keys[1].DestroyedAt == nil || keys[1].ProviderID != "" {
		t.Fatalf("destroyed key info = %+v", keys[1])
	}
}
