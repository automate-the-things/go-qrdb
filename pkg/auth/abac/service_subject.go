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
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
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
// it cannot tell; the evaluation then fails and the call is refused.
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
	record    ServiceRecord
	// replaced is true when the record name resolves to is not the one the
	// request's credential proved.
	replaced bool
}

// resolveService reads the subject's record, once, and only for a service
// when one of policies names services.
func (e *PolicyEvaluator) resolveService(ctx context.Context, policies []*CompiledPolicy, subject *Subject) (serviceSubject, error) {
	svc := serviceSubject{subjectID: subject.ID, tenantID: tenantid.Normalize(subject.TenantID)}
	name, isService := strings.CutPrefix(subject.ID, auth.ServicePrincipalSubjectPrefix)
	if !isService || name == "" {
		return svc, nil
	}
	svc.name = name
	if e.services == nil {
		return svc, nil
	}
	for _, policy := range policies {
		if policy.SubjectMatcher == nil || len(policy.SubjectMatcher.Services) == 0 {
			continue
		}
		record, err := e.services.ResolveService(ctx, svc.tenantID, name)
		if err != nil {
			return serviceSubject{}, err
		}
		svc.record = record
		svc.replaced = subject.serviceID != "" && subject.serviceID != record.ID
		return svc, nil
	}
	return svc, nil
}

// denied reports whether a deny's service entries name the subject. The state
// of the record does not matter.
func (s serviceSubject) denied(entries map[string]bool) bool {
	return entries[s.subjectID] ||
		(s.name != "" && entries[s.name]) ||
		(s.record.ID != "" && entries[s.record.ID])
}

// allowedBy reports whether the service entries of an allow in policyTenant
// name the subject for a request to target: only a service whose record is
// active, and only an allow of the target's own. A service of another tenant is
// named by its record's identifier, since each tenant has its own names.
func (s serviceSubject) allowedBy(policyTenant, target string) func(entries map[string]bool) bool {
	return func(entries map[string]bool) bool {
		if s.name == "" || s.record.ID == "" || !s.record.Active || tenantid.Normalize(policyTenant) != target {
			return false
		}
		if s.tenantID != target {
			return entries[s.record.ID]
		}
		return s.denied(entries)
	}
}

// foreign reports whether the subject is a service of another tenant than
// target. No policy that does not name it admits it there.
func (s serviceSubject) foreign(target string) bool {
	return s.name != "" && s.tenantID != target
}

// allowSelects reports whether an allow of policy applies to the subject for a
// request to target.
func (e *PolicyEvaluator) allowSelects(policy *CompiledPolicy, subject *Subject, service serviceSubject, target string) bool {
	named := service.allowedBy(policy.Tenant, target)
	if service.foreign(target) {
		return policy.SubjectMatcher != nil && named(policy.SubjectMatcher.Services)
	}
	return e.matchesSubject(policy.SubjectMatcher, subject, named)
}

// serviceReplacedError refuses a service principal whose name now belongs to
// another record than the one its credential proved.
type serviceReplacedError struct {
	tenantID, principalID string
}

func (e *serviceReplacedError) Error() string {
	return "abac: service principal " + e.principalID + " of tenant " + e.tenantID + " no longer holds its name"
}

// Unwrap makes the refusal an authorization denial.
func (e *serviceReplacedError) Unwrap() error { return auth.ErrUnauthorized }
