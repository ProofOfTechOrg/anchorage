---
"@proofoftech/breakwater": minor
---

Behavior change for every caller that passes an egress host list: an entry that ends in a number now throws a `TypeError` at construction unless it is a dotted IPv4 address or a wildcard over the end of one. Examples are `127.1`, `2130706433`, `0x7f000001`, and `foo.1`. Such entries never matched a request host before, because the URL parser rewrites or refuses those hosts. The check applies to connector `permissions.egress`, `networkEgress`, `connectorPolicyDrift()`, connector conformance hosts, the single-tenant preset's allowed domains, and `egressFetch()`. `egressDomainAllowed()` returns `false` for such a value instead of throwing.

Migration: before upgrading, remove these entries or replace each with the dotted address it stands for, such as `127.0.0.1` for `127.1`. A list built at module load throws at startup.

Add opt-in `egressFetch()` options for guarding requests from untrusted code: `denyIpLiterals`, `deniedHosts`, `allowedPorts`, `maxRequestBytes`, `maxResponseBytes`, `timeoutMs`, `strictInit`, and `onDecision`, which receives a record per hop and one at completion. Requests behave as before when these options are omitted. The guard does not resolve DNS, so a hostname that resolves to a private address is not refused.

Add the `@proofoftech/breakwater/egress-fetch` entry, which exports the guard, its types, and its errors without loading `@mastra/core` at runtime.

`ConnectorDenialCode` gains `EGRESS_IP_LITERAL_DENIED`, `EGRESS_HOST_DENYLISTED`, `EGRESS_PORT_NOT_ALLOWED`, `EGRESS_REQUEST_BODY_TOO_LARGE`, `EGRESS_RESPONSE_BODY_TOO_LARGE`, and `EGRESS_TIMEOUT`; `EgressGuardMetadata` gains the last three. Add cases for them to any exhaustive `switch`.
