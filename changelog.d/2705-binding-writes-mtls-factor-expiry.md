Added:

- **An `mtls` factor ends with its certificate binding (#2705).** `auth.AuthFactor.ExpiresAt` holds the binding's `NotAfter` and `AuthFactor.IsExpired` compares it. From that instant the factor is absent: it is not listed, looked up, counted as an active factor or handed to a login. Binding the key again with a later end brings it back. `Add` and `Rotate` refuse a factor that carries `ExpiresAt`.
