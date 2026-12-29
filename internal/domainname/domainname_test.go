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

package domainname

import (
	"errors"
	"strings"
	"testing"
)

// refusals are every typed refusal of Normalize.
var refusals = []error{ErrNotDNSName, ErrWildcard, ErrTopLevelDomain}

// requireRefusal fails unless err is want and no other refusal.
func requireRefusal(t *testing.T, name string, err, want error) {
	t.Helper()
	for _, refusal := range refusals {
		if got := errors.Is(err, refusal); got != (refusal == want) {
			t.Errorf("Normalize(%.80q) = %v: is %q = %v, want only %q", name, err, refusal, got, want)
		}
	}
}

func TestNormalize_OneNameOneForm(t *testing.T) {
	for want, forms := range map[string][]string{
		"acme.com":        {"acme.com", "ACME.com", "Acme.Com.", "acme.com.", "ａｃｍｅ.com", "acme。com", "acme.com。"},
		"eng.acme.com":    {"eng.acme.com", "ENG.ACME.COM."},
		"corp.example":    {"corp.example", "Corp.Example."},
		"acme.internal":   {"acme.internal"},
		"github.io":       {"github.io", "GitHub.IO."},
		"r3---sn.acme.co": {"r3---sn.acme.co", "R3---SN.acme.co"},
		"3com.com":        {"3com.com"},
		// Composed, decomposed, upper case and ASCII form.
		"xn--bcher-kva.example": {"bücher.example", "bu\u0308cher.example", "BÜCHER.example.", "xn--bcher-kva.example", "XN--BCHER-KVA.example"},
		// Not folded to "strasse": they are two names.
		"xn--strae-oqa.example": {"straße.example", "xn--strae-oqa.example"},
	} {
		for _, form := range forms {
			got, err := Normalize(form)
			if err != nil || got != want {
				t.Errorf("Normalize(%q) = %q, %v; want %q", form, got, err, want)
			}
		}
	}
}

func TestNormalize_TopLevelDomainRefused(t *testing.T) {
	for _, name := range []string{
		"com", "COM.", "internal", "io", "xn--p1ai", "рф",
		"co.uk", "Co.Uk.", "com.au",
		// Written as a wildcard in the list: the names it matches, and the
		// name every one of them is under.
		"anything.sch.uk", "sch.uk", "anything.ck", "kawasaki.jp",
		// An internationalized registry suffix, in both forms.
		"公司.cn", "xn--55qx5d.cn",
	} {
		_, err := Normalize(name)
		requireRefusal(t, name, err, ErrTopLevelDomain)
	}
}

func TestNormalize_BelowATopLevelDomainAccepted(t *testing.T) {
	for _, name := range []string{
		"acme.co.uk", "acme.anything.sch.uk",
		// Exceptions to a wildcard of the list.
		"www.ck", "city.kawasaki.jp",
		// The private part of the list, a wildcard there included.
		"github.io", "acme.github.io", "blogspot.com", "s3.amazonaws.com",
		"compute.amazonaws.com", "anything.compute.amazonaws.com",
	} {
		if got, err := Normalize(name); err != nil || got != name {
			t.Errorf("Normalize(%q) = %q, %v; want it unchanged", name, got, err)
		}
	}
}

func TestNormalize_WildcardRefused(t *testing.T) {
	for _, name := range []string{"*", "*.acme.com", "acme.*", "a*b.acme.com", "*.com"} {
		_, err := Normalize(name)
		requireRefusal(t, name, err, ErrWildcard)
	}
}

func TestNormalize_NotADNSNameRefused(t *testing.T) {
	for _, name := range []string{
		"", ".", "..", ".acme.com", "acme..com", "acme.com..",
		" acme.com", "acme.com ", "acme .com", "acme.com\n", "acme\x00.com",
		"_dmarc.acme.com", "bob@acme.com", "https://acme.com", "acme.com/x", "acme.com:443",
		"-acme.com", "acme-.com", "acme.com-",
		"127.0.0.1", "10.1", "acme.123", "[::1]", "::1",
		"acme\xff.com",
		"xn--acme-.com", // decodes to plain "acme": a second spelling of acme.com
		"xn--\u00e9.com", "xn--99999999.com",
		"א1a.example", // breaks the bidi rule
		strings.Repeat("a", maxLabel+1) + ".com",
		strings.Repeat("a.", 126) + "com",
		strings.Repeat("a", maxInput+1),
	} {
		_, err := Normalize(name)
		requireRefusal(t, name, err, ErrNotDNSName)
	}
}

func TestNormalize_LongestNames(t *testing.T) {
	label := strings.Repeat("a", maxLabel)
	longest := label + "." + label + "." + label + "." + strings.Repeat("a", maxName-3*(maxLabel+1)-4) + ".com"
	if len(longest) != maxName {
		t.Fatalf("test name has %d octets, want %d", len(longest), maxName)
	}
	for _, name := range []string{longest, longest + "."} {
		if got, err := Normalize(name); err != nil || got != longest {
			t.Errorf("Normalize(%q) = %q, %v; want %q", name, got, err, longest)
		}
	}
}

func FuzzNormalize(f *testing.F) {
	for _, seed := range []string{
		"", ".", "acme.com", "ACME.com.", "com", "co.uk", "sch.uk", "github.io", "*.acme.com",
		"bücher.example", "bu\u0308cher.example", "xn--bcher-kva.example", "xn--acme-.com",
		"acme。com", "a\u200db.example", "127.0.0.1", "-a.com", "א1a.example", "acme\xff.com",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, name string) {
		got, err := Normalize(name)
		if err != nil {
			matched := 0
			for _, refusal := range refusals {
				if errors.Is(err, refusal) {
					matched++
				}
			}
			if got != "" || matched != 1 {
				t.Fatalf("Normalize(%q) = %q, %v: want no name and exactly one typed refusal", name, got, err)
			}
			return
		}
		if len(got) > maxName || !strings.Contains(got, ".") {
			t.Fatalf("Normalize(%q) = %q: too long, or one domain component", name, got)
		}
		for label := range strings.SplitSeq(got, ".") {
			if label == "" || len(label) > maxLabel || strings.Trim(label, "abcdefghijklmnopqrstuvwxyz0123456789-") != "" {
				t.Fatalf("Normalize(%q) = %q: component %q is not in the normal form", name, got, label)
			}
		}
		for _, form := range []string{got, got + ".", strings.ToUpper(got)} {
			if again, err := Normalize(form); err != nil || again != got {
				t.Fatalf("Normalize(%q) = %q, but Normalize(%q) = %q, %v", name, got, form, again, err)
			}
		}
	})
}
