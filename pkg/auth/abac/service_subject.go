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

package abac

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ServiceRecord is what a policy needs of a service principal's record. The
// zero value is a service with no record.
type ServiceRecord struct {
	// ID is the record's identifier.
	ID string
	// Active is false for a disabled principal.
	Active bool
}

// ServiceResolver finds the record of the service principal name in tenantID.
// It returns the zero ServiceRecord when there is none, and an error only when
// it cannot tell; the evaluation then fails and the call is refused. A
// *feature.NotActiveError tells that a member of the cluster does not match
// service subjects by their records yet: then no member does. An empty name asks
// for that alone: it reads no record, and its answer is the zero ServiceRecord.
type ServiceResolver interface {
	ResolveService(ctx context.Context, tenantID, name string) (ServiceRecord, error)
}

// WithServiceResolver resolves the service subjects of policies to their
// records. Without one no service has a record, so no allow that names a
// service applies.
func WithServiceResolver(resolver ServiceResolver) Option {
	return func(o *decoratorOptions) { o.services = resolver }
}

// serviceSubject is the request's subject as a service principal. name is
// empty for any other subject.
type serviceSubject struct {
	subjectID string
	name      string
	tenantID  string
	// target is the tenant the call acts in.
	target string
	// unrecorded is set until every member of the cluster matches by records:
	// an entry then is a subject identifier, in an allow as in a deny, and an
	// allow applies in every tenant.
	unrecorded bool

	services ServiceResolver
	// read is set once the record, or the failure to read it, is known.
	read    bool
	active  bool
	readErr error
}

// serviceOf is the request's subject as the service entries of policies see it.
// It reads no record: it asks whether the cluster matches by records, and only
// when what one of policies decides depends on that. target is the tenant the
// call acts in.
func (e *PolicyEvaluator) serviceOf(ctx context.Context, policies []*CompiledPolicy, subject *Subject, target string) (*serviceSubject, error) {
	svc := &serviceSubject{
		subjectID: subject.ID,
		tenantID:  tenantid.Normalize(subject.TenantID),
		target:    tenantid.Normalize(target),
		services:  e.services,
	}
	if name, isService := strings.CutPrefix(subject.ID, auth.ServicePrincipalSubjectPrefix); isService {
		svc.name = name
	}
	if e.services == nil || !slices.ContainsFunc(policies, svc.activationDecides) {
		return svc, nil
	}
	_, err := e.services.ResolveService(ctx, svc.tenantID, "")
	var inactive *feature.NotActiveError
	if errors.As(err, &inactive) {
		svc.unrecorded = true
		return svc, nil
	}
	if err != nil {
		return nil, err
	}
	return svc, nil
}

// activationDecides reports whether policy can decide differently for the
// subject before the cluster matches by records than after: when an entry is
// the subject, by identifier or by name, or when the policy is of a tenant
// whose allow admits the service only before.
func (s *serviceSubject) activationDecides(policy *CompiledPolicy) bool {
	var entries map[string]bool
	if policy.SubjectMatcher != nil {
		entries = policy.SubjectMatcher.Services
	}
	return s.denied(entries) || !s.admittedBy(policy.Tenant)
}

// denied reports whether a deny's service entries name the subject: by its
// subject identifier or its name. Neither needs the record, so a deny outlives
// it.
func (s *serviceSubject) denied(entries map[string]bool) bool {
	return entries[s.subjectID] || (!s.unrecorded && s.name != "" && entries[s.name])
}

// admittedBy reports whether an allow in policyTenant can apply to the
// subject at all. A service in a tenant other than its own is admitted by that
// tenant's policies only, never by a platform-wide one of the system tenant.
func (s *serviceSubject) admittedBy(policyTenant string) bool {
	return s.unrecorded || s.name == "" || s.tenantID == s.target || tenantid.Normalize(policyTenant) == s.target
}

// namedBy reports whether the service entries of an allow in policyTenant name
// the subject. Once the cluster matches by records, the entry names only a
// service of that tenant, and the allow applies only when hasActiveRecord.
func (s *serviceSubject) namedBy(policyTenant string, entries map[string]bool) bool {
	if s.unrecorded {
		return s.denied(entries)
	}
	return s.name != "" && tenantid.Normalize(policyTenant) == s.tenantID && s.denied(entries)
}

// hasActiveRecord reports whether an allow that names the subject may apply to
// it: always until the cluster matches by records, and then while its record is
// active. It reads the record once for the request, and answers false when it
// cannot; readErr then holds the reason.
func (s *serviceSubject) hasActiveRecord(ctx context.Context) bool {
	if s.unrecorded {
		return true
	}
	if !s.read && s.services != nil {
		s.read = true
		var record ServiceRecord
		record, s.readErr = s.services.ResolveService(ctx, s.tenantID, s.name)
		s.active = s.readErr == nil && record.ID != "" && record.Active
	}
	return s.active
}
