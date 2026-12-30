Changed:

- **Factor metadata keys that begin with `passkey_` belong to the server (#2705).** `Add` and `Rotate` of a user's auth factors refuse them on every transport, in any letter case, with the error an `attest_` key gets. The host that ran the enrolment ceremony records a passkey's public key, flags and sign count on a `fido2` factor through `AttestationRecorder`, under the new names `sdk.MetadataPasskeyPublicKey`, `sdk.MetadataPasskeyFlags` and `sdk.MetadataPasskeySignCount`; the prefix is `sdk.PasskeyMetadataPrefix`.
