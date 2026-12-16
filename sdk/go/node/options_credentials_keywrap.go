package node

import "github.com/jeremyhahn/go-qrdb/pkg/credentials"

// WithCredentialKeyWrapper selects the key-wrap strategy that wraps the
// credential data key (credentials.NewSoftwareKeyWrapper, or a KeyWrapper
// backed by an HSM or KMS). Without it, the node uses the software strategy
// with a key-encryption key kept in the credential store. A node that
// restarts under a different strategy refuses credential reads with
// credentials.ErrKeyWrapStrategyMismatch.
func WithCredentialKeyWrapper(w credentials.KeyWrapper) NodeOption {
	return func(o *nodeOptions) { o.credentialKeyWrapper = w }
}
