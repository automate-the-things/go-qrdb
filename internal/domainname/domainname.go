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

// Package domainname decides what the name of a trusted domain may be
// (docs/plans/2733.md, decision K1): it turns a string into the one normal
// form of a DNS name, or refuses it with a typed error.
//
// The public suffix list is compiled into the build, so two builds may answer
// differently about one name. Normalize is therefore called on the node that
// proposes a change, before it proposes, and never while a replicated change
// is applied.
package domainname

import (
	"errors"
	"fmt"
	"strings"

	"golang.org/x/net/idna"
	"golang.org/x/net/publicsuffix"
)

var (
	// ErrNotDNSName refuses a string that is not a DNS name.
	ErrNotDNSName = errors.New("not a DNS name")

	// ErrWildcard refuses a name that holds a wildcard. A trusted domain
	// already covers every name under it.
	ErrWildcard = errors.New("a trusted domain cannot be a wildcard")

	// ErrTopLevelDomain refuses a name of one domain component and a registry
	// suffix.
	ErrTopLevelDomain = errors.New("a top-level domain cannot be a trusted domain")
)

const (
	// maxInput bounds, in bytes, the string Normalize works on. A name's
	// Unicode form is longer than its ASCII form, so this is well above
	// maxName.
	maxInput = 2048

	// maxName and maxLabel are the DNS limits on the ASCII form, in octets.
	maxName  = 253
	maxLabel = 63
)

// profile maps a name to its ASCII form as a lookup does (RFC 5891 section 5,
// UTS #46): case, width and Unicode normalization are folded, and only
// letters, digits and hyphens pass. Hyphens are left to isDNSName, because
// this package's own check would refuse names in use ("r3---sn.example.com").
var profile = idna.New(idna.MapForLookup(), idna.BidiRule(), idna.CheckHyphens(false))

// Normalize returns the normal form of name: lower case, in ASCII (an
// internationalized name in its xn-- form), with no trailing dot. Two strings
// are the same trusted domain exactly when their normal forms are equal, and
// the normal form of a normal form is itself.
//
// It refuses with ErrWildcard, ErrNotDNSName or ErrTopLevelDomain. A name in
// the private part of the public suffix list ("github.io") is not refused.
func Normalize(name string) (string, error) {
	if len(name) > maxInput {
		return "", fmt.Errorf("%w: longer than %d octets", ErrNotDNSName, maxName)
	}
	if strings.Contains(name, "*") {
		return "", fmt.Errorf("%w: %q", ErrWildcard, name)
	}
	ascii, err := profile.ToASCII(name)
	if err != nil {
		return "", fmt.Errorf("%w: %q: %w", ErrNotDNSName, name, err)
	}
	// Trimmed after the mapping, which also folds the other forms of the dot.
	ascii = strings.TrimSuffix(ascii, ".")
	if !isDNSName(ascii) {
		return "", fmt.Errorf("%w: %q", ErrNotDNSName, name)
	}
	if isTopLevelDomain(ascii) {
		return "", fmt.Errorf("%w: %q", ErrTopLevelDomain, name)
	}
	return ascii, nil
}

// isDNSName reports whether the lower-case ASCII name keeps the DNS limits:
// its length, no empty or overlong component, no component that starts or ends
// with a hyphen. A last component of digits only is an IPv4 address, or part
// of one, and no top-level domain.
func isDNSName(name string) bool {
	if len(name) > maxName {
		return false
	}
	last := ""
	for label := range strings.SplitSeq(name, ".") {
		if label == "" || len(label) > maxLabel || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		last = label
	}
	return strings.Trim(last, "0123456789") != ""
}

// isTopLevelDomain reports whether the normalized name is one domain component
// or a registry suffix: a name the ICANN part of the public suffix list
// matches whole.
//
// The list writes some registries only as a wildcard ("*.sch.uk"), which
// matches every name one component below sch.uk but not sch.uk itself. Holding
// sch.uk would cover all of them, so it is a registry suffix too. The probe
// asks for a component no list entry spells, which only a wildcard matches.
func isTopLevelDomain(name string) bool {
	if !strings.Contains(name, ".") {
		return true
	}
	for _, candidate := range []string{name, "*." + name} {
		if suffix, icann := publicsuffix.PublicSuffix(candidate); icann && suffix == candidate {
			return true
		}
	}
	return false
}
