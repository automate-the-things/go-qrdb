Changed:

- **The stored form of a user's auth factors has its own package (#2705).** `pkg/auth/factorrecord` holds the factor keys, the factor-set record and the planning of the guarded batch that enrolls, revokes or deletes a factor; `pkg/service` commits what it plans. Behaviour, errors and stored bytes do not change: `service.FactorSetSealedError`, `service.ErrFactorSetSealed` and `service.FactorSetDecodeError` are now aliases of `factorrecord.SetSealedError`, `factorrecord.ErrSetSealed` and `factorrecord.SetDecodeError`.
