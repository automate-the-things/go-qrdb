# Credential store backends

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

Where a credential's value is kept. The barrier store is the local backend and the default. Other backends are registered by the composer; this repository defines the contract, the custody class and the conformance suite, and ships no cloud code. go-xkms `secrets-backends` implements the cloud backends; go-quicbaas `secrets` composes them into the secrets service.

## Acceptance

The credential store keeps each tenant's values through a backend chosen by configuration from a registry with an exported registration function: `local` (the barrier store) is built in, and a name that is not registered is refused at start with a typed error. A backend returns a descriptor with its provider and its custody class (`platform`, `provider-envelope`, `provider-plaintext`); the class is recorded with every credential, returned with every read on every transport, and written to the audit record. Versions, rotation and the rotation claim behave the same on every backend, proven by one exported conformance suite that the local backend and a fake remote backend pass in CI. A credential with a release-on-evidence policy is refused in a `provider-plaintext` store with a typed error. Moving a credential between backends is one audited operation that leaves no copy in the old one.

Acceptance: on every pull request the exported conformance suite passes on `local` and on a fake remote backend; an unregistered name fails start with the typed error; a release-on-evidence credential is refused by a `provider-plaintext` fake; a move leaves no copy in the source backend and one audit record.
