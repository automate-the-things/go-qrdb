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

package writerclass

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	dberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
)

func owner(kind, name string) OwnerReference {
	return OwnerReference{Kind: kind, Name: name}
}

func TestRecord_Validate(t *testing.T) {
	cases := []struct {
		name string
		rec  Record
		ok   bool
	}{
		{"seed", Record{Class: ClassSeed}, true},
		{"api", Record{Class: ClassAPI}, true},
		{"descriptor", Record{Class: ClassDescriptor}, true},
		{"controller with owner", Record{Class: ClassController, Owner: owner("service", "web")}, true},
		{"no class", Record{}, false},
		{"unknown class", Record{Class: "operator"}, false},
		{"controller without owner", Record{Class: ClassController}, false},
		{"controller owner without kind", Record{Class: ClassController, Owner: owner("", "web")}, false},
		{"controller owner without name", Record{Class: ClassController, Owner: owner("service", "")}, false},
		{"api with owner", Record{Class: ClassAPI, Owner: owner("service", "web")}, false},
		{"seed with owner", Record{Class: ClassSeed, Owner: owner("service", "web")}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.rec.Validate()
			if tc.ok && err != nil {
				t.Fatalf("Validate(%+v) = %v, want nil", tc.rec, err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("Validate(%+v) = nil, want an error", tc.rec)
			}
		})
	}
}

func TestCheck_OneManager(t *testing.T) {
	api := Record{Class: ClassAPI}
	seed := Record{Class: ClassSeed}
	desc := Record{Class: ClassDescriptor}
	ctlWeb := Record{Class: ClassController, Owner: owner("service", "web")}
	ctlWebCopy := Record{Class: ClassController, Owner: owner("service", "web")}
	ctlDB := Record{Class: ClassController, Owner: owner("service", "db")}
	writes := []Op{OpUpdate, OpDelete, OpPrune}

	t.Run("create with no held record", func(t *testing.T) {
		for _, w := range []Record{api, seed, desc, ctlWeb} {
			if err := Check(Record{}, w, OpCreate); err != nil {
				t.Fatalf("Check(create by %s) = %v, want nil", w, err)
			}
		}
	})

	t.Run("the manager writes", func(t *testing.T) {
		for _, held := range []Record{api, seed, desc, ctlWeb} {
			for _, op := range append([]Op{OpCreate}, writes...) {
				if err := Check(held, held, op); err != nil {
					t.Fatalf("Check(%s by its manager %s) = %v, want nil", op, held, err)
				}
			}
		}
		if err := Check(ctlWeb, ctlWebCopy, OpUpdate); err != nil {
			t.Fatalf("Check(same owner, distinct pointers) = %v, want nil", err)
		}
	})

	t.Run("every ordered pair of classes", func(t *testing.T) {
		managers := []Record{seed, api, desc, ctlWeb}
		for _, held := range managers {
			for _, writer := range managers {
				for _, op := range append([]Op{OpCreate}, writes...) {
					err := Check(held, writer, op)
					if held.Class == writer.Class {
						if err != nil {
							t.Fatalf("Check(%s held by %s, writer %s) = %v, want nil", op, held, writer, err)
						}
						continue
					}
					var re *RefusedError
					if !errors.As(err, &re) || !errors.Is(err, ErrRefused) {
						t.Fatalf("Check(%s held by %s, writer %s) = %v, want *RefusedError", op, held, writer, err)
					}
					if re.Op != op || re.Held != held || re.Writer != writer {
						t.Fatalf("RefusedError = %+v, want op %s held %s writer %s", re, op, held, writer)
					}
				}
			}
		}
	})

	t.Run("a controller of the same owner name but another kind is refused", func(t *testing.T) {
		ctlTenantWeb := Record{Class: ClassController, Owner: owner("tenant", "web")}
		for _, op := range append([]Op{OpCreate}, writes...) {
			if err := Check(ctlWeb, ctlTenantWeb, op); !errors.Is(err, ErrRefused) {
				t.Fatalf("Check(%s held by %s, writer %s) = %v, want ErrRefused", op, ctlWeb, ctlTenantWeb, err)
			}
		}
	})

	t.Run("another owner is refused", func(t *testing.T) {
		for _, op := range writes {
			if err := Check(ctlWeb, ctlDB, op); !errors.Is(err, ErrRefused) {
				t.Fatalf("Check(%s by another owner) = %v, want ErrRefused", op, err)
			}
		}
	})

	t.Run("a writer with no class is refused", func(t *testing.T) {
		for _, held := range []Record{{}, api} {
			for _, op := range append([]Op{OpCreate}, writes...) {
				if err := Check(held, Record{}, op); !errors.Is(err, ErrRefused) {
					t.Fatalf("Check(%s, no writer) = %v, want ErrRefused", op, err)
				}
			}
		}
	})

	t.Run("an invalid writer is refused", func(t *testing.T) {
		bad := []Record{
			{Class: "operator"},
			{Class: ClassController},
			{Class: ClassAPI, Owner: owner("service", "web")},
		}
		for _, w := range bad {
			if err := Check(Record{}, w, OpCreate); !errors.Is(err, ErrRefused) {
				t.Fatalf("Check(create by invalid %+v) = %v, want ErrRefused", w, err)
			}
		}
	})

	t.Run("an object with no held record is refused", func(t *testing.T) {
		for _, op := range writes {
			if err := Check(Record{}, api, op); !errors.Is(err, ErrRefused) {
				t.Fatalf("Check(%s with no held record) = %v, want ErrRefused", op, err)
			}
		}
	})

	t.Run("an invalid held record is refused", func(t *testing.T) {
		held := Record{Class: "operator"}
		if err := Check(held, held, OpUpdate); !errors.Is(err, ErrRefused) {
			t.Fatalf("Check(invalid held) = %v, want ErrRefused", err)
		}
	})

	t.Run("an unknown op is refused", func(t *testing.T) {
		if err := Check(api, api, Op("status")); !errors.Is(err, ErrRefused) {
			t.Fatalf("Check(unknown op) = %v, want ErrRefused", err)
		}
	})
}

func TestRefusedError_Is(t *testing.T) {
	err := Check(Record{Class: ClassDescriptor}, Record{Class: ClassAPI}, OpPrune)
	var re *RefusedError
	if !errors.As(err, &re) {
		t.Fatalf("Check = %v, want *RefusedError", err)
	}
	re.Kind, re.Name = "service", "web"

	if !errors.Is(err, ErrRefused) {
		t.Fatal("errors.Is(RefusedError, ErrRefused) = false")
	}
	wrapped := fmt.Errorf("store: %w", err)
	if !errors.Is(wrapped, ErrRefused) {
		t.Fatal("errors.Is(wrapped RefusedError, ErrRefused) = false")
	}
	var got *RefusedError
	if !errors.As(wrapped, &got) || got != re {
		t.Fatal("errors.As(wrapped, *RefusedError) did not return the error")
	}
	if errors.Is(errors.New("writer class: write refused"), ErrRefused) {
		t.Fatal("an unrelated error matched ErrRefused")
	}

	msg := err.Error()
	for _, want := range []string{"prune", "service", `"web"`, "descriptor", "api"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("Error() = %q, want it to name %q", msg, want)
		}
	}

	ctl := Record{Class: ClassController, Owner: owner("service", "web")}
	msg = (&RefusedError{Op: OpDelete, Held: ctl, Writer: Record{}}).Error()
	for _, want := range []string{"delete", "controller(service/web)", "writer none"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("Error() = %q, want it to name %q", msg, want)
		}
	}
}

// TestRefusedError_PresentsErrConflict: a refusal is classified by code, as a
// conflict no retry resolves, and keeps its own type.
func TestRefusedError_PresentsErrConflict(t *testing.T) {
	refusal := Check(Record{Class: ClassDescriptor}, Record{Class: ClassAPI}, OpDelete)
	for name, err := range map[string]error{
		"bare":    refusal,
		"wrapped": fmt.Errorf("store: %w", refusal),
	} {
		t.Run(name, func(t *testing.T) {
			var qe *dberrors.QRDBError
			if !errors.As(err, &qe) {
				t.Fatalf("errors.As(%v, *QRDBError) = false", err)
			}
			if qe.Code != dberrors.ErrConflict || qe.Retry {
				t.Fatalf("QRDBError code %s, retry %v; want %s, false", qe.Code, qe.Retry, dberrors.ErrConflict)
			}
			if qe.Op != "writerclass.delete" {
				t.Fatalf("QRDBError.Op = %q, want writerclass.delete", qe.Op)
			}
			if !errors.Is(qe, ErrRefused) {
				t.Fatal("the presented QRDBError does not wrap the refusal")
			}
			if dberrors.IsRetryable(err) {
				t.Fatal("IsRetryable = true, want false")
			}
		})
	}

	var other *strconv.NumError
	if errors.As(refusal, &other) {
		t.Fatal("the refusal presented itself as an unrelated type")
	}
}

func TestWithWriter(t *testing.T) {
	if _, ok := WriterFrom(context.Background()); ok {
		t.Fatal("WriterFrom(background) reported a writer")
	}
	rec := Record{Class: ClassController, Owner: owner("service", "web")}
	got, ok := WriterFrom(WithWriter(context.Background(), rec))
	if !ok || got != rec {
		t.Fatalf("WriterFrom = %+v, %v; want %+v, true", got, ok, rec)
	}
}

// TestWithWriter_BindsCopy: a caller that changes its record after
// WithWriter, or the record WriterFrom returned, cannot change the bound
// writer.
func TestWithWriter_BindsCopy(t *testing.T) {
	rec := Record{Class: ClassController, Owner: owner("service", "web")}
	ctx := WithWriter(context.Background(), rec)

	rec.Class = ClassAPI
	rec.Owner.Kind, rec.Owner.Name = "tenant", "db"
	got, ok := WriterFrom(ctx)
	want := Record{Class: ClassController, Owner: owner("service", "web")}
	if !ok || got != want {
		t.Fatalf("WriterFrom after the caller changed its record = %+v, %v; want %+v, true", got, ok, want)
	}

	got.Owner.Name = "db"
	again, _ := WriterFrom(ctx)
	if again != want {
		t.Fatalf("WriterFrom after the caller changed the returned record = %+v; want %+v", again, want)
	}
}
