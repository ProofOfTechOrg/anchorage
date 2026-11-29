---
"@proofoftech/breakwater": minor
---

The guarded fetch strips `Authorization`, `Cookie`, `Proxy-Authorization` and every header named in `credentialHeaders` (connector `policies.credentialHeaders`) on every followed redirect, including same-origin redirects. It refuses HTTPS-to-HTTP redirects with `EGRESS_REDIRECT_SCHEME_DOWNGRADE` and effective port changes with `EGRESS_REDIRECT_PORT_CHANGED`, except HTTP port 80 upgrading to HTTPS port 443. The guard previously resent custom credential headers on redirects, including in cleartext after a downgrade.

Declare every secret-bearing header name in `credentialHeaders`. Configure the final endpoint directly if it needs credentials. If an endpoint responds to a write with a redirect, call it with `redirect: 'manual'` and handle the redirect response in the connector.
