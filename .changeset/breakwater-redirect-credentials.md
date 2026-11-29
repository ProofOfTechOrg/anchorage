---
"@proofoftech/breakwater": minor
---

The guarded fetch strips `Authorization`, `Cookie`, `Proxy-Authorization` and every header named in the new `credentialHeaders` option (connector `policies.credentialHeaders`) on every followed redirect, same-origin included, and refuses an `https:` to `http:` redirect or a change of effective port with `EGRESS_REDIRECT_SCHEME_DOWNGRADE` or `EGRESS_REDIRECT_PORT_CHANGED` before the hop is sent. Security: a credential bound to a custom header was re-sent on redirect, including in cleartext after a downgrade. Migration: declare every secret-bearing header name; a connector whose final endpoint needs credentials configures that endpoint directly instead of relying on a redirect.
