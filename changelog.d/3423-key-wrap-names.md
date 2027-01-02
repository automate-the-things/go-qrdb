Added:

- feat(sdk): an embedder that imports only `sdk/go` supplies its own key-wrap provider and matches the errors of the seam by name: `sdk.KeyWrapProvider`, `sdk.KeyWrapRegistry`, `sdk.KeyWrapProviderFactory`, `sdk.NewKeyWrapRegistry` and the `sdk.KeyWrap...Error` types, with `WithKeyWrapProvider` and `WithKeyWrapRegistry` in `sdk/go/server`. The verifiable log gains `sdk.VlogLogID`, `sdk.VlogSignedHead`, `sdk.VlogVerifyHead`, `sdk.VlogLogExistsError` and `sdk.VlogLogNotFoundError`. All are aliases; no behaviour changes (#3423).
