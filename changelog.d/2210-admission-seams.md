Added:

- feat(placementpolicy): `Evaluator.Admit` answers whether a node may serve a tenant from the tenant's signed placement policy (named set, or selector and spread keys over attested attributes); the composer's `WithNodeAttributeSource` and `WithNodeAdmission` seams (server and `sdk/go/node`) feed it, and a missing or failing seam refuses with `NodeRefusedError`.
