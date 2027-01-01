Added:

- feat(clusterkeys): key delivery and tenant barrier init follow the tenant's signed placement policy: a node outside the serving set is sent no sealed key, refuses one it is sent, and neither initializes nor arms the tenant's barrier, even while placement still names it. The owner-sealed blob of a tenant whose policy requires attestation is never shipped (`AttestedTenantBlobRefusedError`). `WithNodeAttributeSource` and `WithNodeAdmission` are not consulted yet, so a selector or attestation-requiring policy refuses every node.
