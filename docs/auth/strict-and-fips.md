# Strict and FIPS: two switches

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2027-01-01
> Conflicts with this document are defects. Fix them here first.

Strict is about **who may do what**. FIPS mode is about **the cryptography**.
They are set in different places. FIPS mode turns strict on; strict never turns
FIPS mode on.

| | Strict | FIPS mode |
|---|---|---|
| The question it answers | Can one account hold all the power, and how far apart are tenants kept? | Is every cryptographic operation done by the FIPS 140-3 module, with approved algorithms? |
| Where it is set | Two settings of the configuration: `auth.separation_of_duties: true` and `tenant.isolation_policy: strict` | The build and the start of the program: built with `GOFIPS140`, run with `GODEBUG=fips140=only`. No key of the configuration turns it on. `fips140=on` counts as FIPS mode too, but lets algorithms that are not approved through; `only` is the one to run |
| Can it be relaxed | `auth.separation_of_duties` by a change of the configuration. The isolation floor only tightens | Not at run time. A program without the mode is another build or another start |
| What it brings along | Nothing of FIPS mode | Both strict settings, whatever the configuration says |
| Specification | rows [`separation-of-duties`](../SPEC.md) and [`strict-tenant-isolation`](../SPEC.md) | row [`fips-140-3`](../SPEC.md) |

## "Strict" has two settings

| Setting | What it does |
|---|---|
| `auth.separation_of_duties` | No account is both Security Officer and administrator. What is the Security Officer's alone is done by a separate account. The role Owner, which can do everything, is not made and not honoured |
| `tenant.isolation_policy: strict` | The floor for every tenant: no tenant is kept apart less than strictly |

Each can be set without the other. In FIPS mode both are on, and a node that
cannot confirm the isolation floor does not start.

## What FIPS mode changes beyond strict

- Algorithms that are not approved are refused, X25519 among them: a cluster
  enrols with the P-256 suite, and a share holder's key has to be of an
  approved suite ([FIPS 140-3 mode](../seal/fips140-mode.md)).
- Planned: every sign-in is FIPS certified. A passkey needs a model with a
  FIPS 140 certification (row `authenticator-list`). A client certificate needs
  an approved algorithm and a stated FIPS level, and so do a PIV card and a
  token (row `sign-in-key-policy`). A key has to be in hardware unless the
  tenant allows software keys, which FIPS 140 permits at level 1.

A strict node that is not in FIPS mode has none of these rules. It takes the
sign-ins its tenant's own policy allows.

## What holds for both

Planned, row `client-certificate-policy`:

- A person always signs in with a passkey, without a client certificate. The
  session is then bound to a key.
- A plain bearer token is refused.

## Which node is it

| Question | Where the answer is |
|---|---|
| Is the strict posture on | The line in the log at the start, and the cluster's record of the posture ([identity and RBAC](../identity-rbac/api.md)). A host reads `Node.StrictSeparation()` |
| Is FIPS mode on | `fips140` in the line in the log at the start |

## Which one to choose

- One person runs the database, with no rule from outside: neither.
- An auditor asks for separate duties, for PCI DSS or HIPAA: strict, both
  settings.
- A contract asks for FIPS 140-3, for FedRAMP for one: FIPS mode, and strict
  comes with it.
