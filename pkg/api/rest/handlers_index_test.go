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

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestHandleIndexList_NilService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	req := httptest.NewRequest(http.MethodGet, "/index/list", nil)
	rec := httptest.NewRecorder()
	s.dispatch(rec, req)
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleIndexList_Success(t *testing.T) {
	svc := &mockIndexService{
		listIndexesFn: func(_ context.Context) ([]string, error) {
			return []string{"by-name", "by-age"}, nil
		},
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithIndex(svc))
	req := httptest.NewRequest(http.MethodGet, "/index/list", nil)
	rec := httptest.NewRecorder()
	s.dispatch(rec, req)
	assertStatus(t, rec, http.StatusOK)

	var resp indexListResponse
	decodeJSON(t, rec, &resp)
	if len(resp.Names) != 2 || resp.Names[0] != "by-name" || resp.Names[1] != "by-age" {
		t.Errorf("names = %v, want [by-name by-age]", resp.Names)
	}
}

func TestHandleIndexList_ServiceError(t *testing.T) {
	svc := &mockIndexService{
		listIndexesFn: func(_ context.Context) ([]string, error) {
			return nil, &service.IndexNotFoundError{Name: "idx"}
		},
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithIndex(svc))
	req := httptest.NewRequest(http.MethodGet, "/index/list", nil)
	rec := httptest.NewRecorder()
	s.dispatch(rec, req)
	assertStatus(t, rec, http.StatusNotFound)
}

// malformedIndexText lists the contents of a JSON string that name no text:
// bytes that are not UTF-8 and escapes of a surrogate without its pair.
var malformedIndexText = []struct{ name, text string }{
	{"invalid byte", "a\xff"},
	{"truncated sequence", "a\xe2\x82"},
	{"surrogate encoded as bytes", "\xed\xa0\x80"},
	{"lone high surrogate", `a\ud83d`},
	{"lone low surrogate", `a\ude42`},
	{"high surrogate then letter", `\ud83d\u0041`},
	{"surrogates reversed", `\ude42\ud83d`},
}

// postIndexBody sends body, byte for byte, to path on an HTTP server that
// serves the index routes from svc, and returns the status.
func postIndexBody(t *testing.T, svc service.IndexServicer, path, body string) int {
	t.Helper()
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(svc))
	ts := httptest.NewServer(http.HandlerFunc(srv.dispatch))
	defer ts.Close()

	resp, err := ts.Client().Post(ts.URL+path, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatalf("close response body: %v", err)
	}
	return resp.StatusCode
}

// TestHandleIndexScan_MalformedText pins that a scan whose text is malformed
// is refused before the index is read, rather than run over the range that
// U+FFFD in place of the malformed part would name.
func TestHandleIndexScan_MalformedText(t *testing.T) {
	fields := []struct{ name, before, after string }{
		{"start", `{"index_name":"idx1","start":"`, `","end":"z"}`},
		{"end", `{"index_name":"idx1","start":"a","end":"`, `"}`},
		{"index_name", `{"index_name":"`, `","start":"a","end":"z"}`},
	}
	for _, field := range fields {
		for _, tt := range malformedIndexText {
			t.Run(field.name+"/"+tt.name, func(t *testing.T) {
				svc := &mockIndexService{
					scanFn: func(_ context.Context, name string, start, end []byte) (map[string][][]byte, error) {
						t.Errorf("the index was read: name %q, start %q, end %q", name, start, end)
						return nil, nil
					},
				}
				if got := postIndexBody(t, svc, "/index/scan", field.before+tt.text+field.after); got != http.StatusBadRequest {
					t.Errorf("status = %d, want %d", got, http.StatusBadRequest)
				}
			})
		}
	}
}

// TestHandleIndexScan_WellFormedText pins the text a bound may hold: a
// surrogate pair is one character, and U+FFFD is a character like any other
// when the caller sent it.
func TestHandleIndexScan_WellFormedText(t *testing.T) {
	tests := []struct{ name, text, want string }{
		{"surrogate pair", `a\ud83d\ude42`, "a\U0001F642"},
		{"literal character outside the BMP", "a\U0001F642", "a\U0001F642"},
		{"literal U+FFFD", "a\uFFFD", "a\uFFFD"},
		{"escaped U+FFFD", `a\ufffd`, "a\uFFFD"},
		{"escaped backslash before a surrogate's digits", `a\\ud83d`, `a\ud83d`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotStart, gotEnd []byte
			svc := &mockIndexService{
				scanFn: func(_ context.Context, _ string, start, end []byte) (map[string][][]byte, error) {
					gotStart, gotEnd = start, end
					return nil, nil
				},
			}
			body := `{"index_name":"idx1","start":"` + tt.text + `","end":"` + tt.text + `"}`
			if got := postIndexBody(t, svc, "/index/scan", body); got != http.StatusOK {
				t.Fatalf("status = %d, want %d", got, http.StatusOK)
			}
			if want := []byte(tt.want); !reflect.DeepEqual(gotStart, want) || !reflect.DeepEqual(gotEnd, want) {
				t.Errorf("bounds = %q, %q, want %q", gotStart, gotEnd, want)
			}
		})
	}
}

// TestHandleIndexCreate_MalformedText pins that no index is created under a
// name, over a field or in a key scope other than the one the caller sent.
func TestHandleIndexCreate_MalformedText(t *testing.T) {
	fields := []struct{ name, before, after string }{
		{"name", `{"name":"`, `","field_name":"Email"}`},
		{"field_name", `{"name":"idx1","field_name":"`, `"}`},
		{"key_prefix", `{"name":"idx1","field_name":"Email","key_prefix":"`, `"}`},
	}
	for _, field := range fields {
		for _, tt := range malformedIndexText {
			t.Run(field.name+"/"+tt.name, func(t *testing.T) {
				svc := &mockIndexService{
					createIndexFn: func(_ context.Context, name, fieldName string, config index.IndexConfig) error {
						t.Errorf("an index was created: name %q, field %q, key prefix %q", name, fieldName, config.KeyPrefix)
						return nil
					},
				}
				if got := postIndexBody(t, svc, "/index/create", field.before+tt.text+field.after); got != http.StatusBadRequest {
					t.Errorf("status = %d, want %d", got, http.StatusBadRequest)
				}
			})
		}
	}
}

// TestHandleIndexDrop_MalformedText pins that no index is dropped under a name
// other than the one the caller sent.
func TestHandleIndexDrop_MalformedText(t *testing.T) {
	for _, tt := range malformedIndexText {
		t.Run(tt.name, func(t *testing.T) {
			svc := &mockIndexService{
				dropIndexFn: func(_ context.Context, name string) error {
					t.Errorf("an index was dropped: name %q", name)
					return nil
				},
			}
			if got := postIndexBody(t, svc, "/index/drop", `{"name":"`+tt.text+`"}`); got != http.StatusBadRequest {
				t.Errorf("status = %d, want %d", got, http.StatusBadRequest)
			}
		})
	}
}

// TestHandleIndex_TrailingInput pins that a request is refused before the index
// is touched when anything but white space follows its JSON value.
func TestHandleIndex_TrailingInput(t *testing.T) {
	requests := []struct{ path, body string }{
		{"/index/create", `{"name":"idx1","field_name":"Email"}`},
		{"/index/drop", `{"name":"idx1"}`},
		{"/index/scan", `{"index_name":"idx1","start":"a","end":"z"}`},
	}
	tails := []struct {
		name, text string
		want       int
	}{
		{"white space", " \r\n\t", http.StatusOK},
		{"invalid byte", "\xff", http.StatusBadRequest},
		{"invalid byte after white space", "\n\xff", http.StatusBadRequest},
		{"text", "x", http.StatusBadRequest},
		{"second value", `{"name":"idx2"}`, http.StatusBadRequest},
		{"closing brace", "}", http.StatusBadRequest},
	}
	for _, request := range requests {
		for _, tail := range tails {
			t.Run(request.path+"/"+tail.name, func(t *testing.T) {
				calls := 0
				svc := &mockIndexService{
					createIndexFn: func(context.Context, string, string, index.IndexConfig) error {
						calls++
						return nil
					},
					dropIndexFn: func(context.Context, string) error {
						calls++
						return nil
					},
					scanFn: func(context.Context, string, []byte, []byte) (map[string][][]byte, error) {
						calls++
						return nil, nil
					},
				}
				if got := postIndexBody(t, svc, request.path, request.body+tail.text); got != tail.want {
					t.Errorf("status = %d, want %d", got, tail.want)
				}
				wantCalls := 0
				if tail.want == http.StatusOK {
					wantCalls = 1
				}
				if calls != wantCalls {
					t.Errorf("index calls = %d, want %d", calls, wantCalls)
				}
			})
		}
	}
}

// TestHandleIndexQuery_ValueBytes pins that the exact-match value, which the
// URL carries percent-encoded, reaches the index as the bytes the caller sent,
// UTF-8 or not.
func TestHandleIndexQuery_ValueBytes(t *testing.T) {
	var gotValue []byte
	svc := &mockIndexService{
		queryFn: func(_ context.Context, _ string, value []byte) ([][]byte, error) {
			gotValue = value
			return nil, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(svc))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, httptest.NewRequest(http.MethodGet, "/index/query?index_name=idx1&value=a%FF", nil))
	assertStatus(t, rec, http.StatusOK)
	if want := []byte("a\xff"); !reflect.DeepEqual(gotValue, want) {
		t.Errorf("value = %q, want %q", gotValue, want)
	}
}
