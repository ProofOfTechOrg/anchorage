# Proposal: model gateway policy

> Status: partially implemented. `createGuardedAgent()` supports [construction-time provider and endpoint host allowlists](../../packages/breakwater/README.md#model-providers-and-endpoint-hosts). `PolicyEngine` ships content inspection. See [Breakwater architecture](../breakwater-architecture.md) and [Policy engine](../policy-engine-design.md).

Mastra's `Agent` class handles model routing, provider normalization, and tool calling natively. This document covers the policy layer Anchorage adds on top of `Agent.generate()`.

## Model routing and planned budget checks

| Policy | Status | Description |
|---|---|---|
| Provider allowlist | Shipped | Restrict provider IDs in guarded-agent model configuration |
| Endpoint host allowlist | Shipped | Restrict endpoint hostnames in guarded-agent model configuration |
| Budget check | Planned | Per-workflow or per-team spend limits in D1 (extends Mastra's `CostGuardProcessor`, which caps cost per run/resource/thread) |

## Planned and partial post-gate policies

| Policy | Status | Description |
|---|---|---|
| Output schema validation | Shipped | Guarded agents built with `structuredOutput` validate results against the supplied schema and evaluate them before saving or releasing them through `generate()` or `stream()` |
| Content moderation | Partial | `PolicyEngine`, `piiSecrets()`, and `classifierPolicy()` ship; default prompt-injection and toxicity policies do not |
| Quality scoring | Planned | Mastra construction-time scorers can pass through, but Anchorage adds no scoring policy or post-gate contract |

## Relationship to Mastra processors

The shipped guarded path uses Breakwater's `RBACMiddleware` and `PolicyEngine` as mandatory Mastra processors. `createGuardedAgent()` fixes the model, processors, execution limits, and tool choice at construction, then rejects per-call overrides that could remove those controls.

For [guarded structured calls](../../packages/breakwater/README.md#structured-output), Breakwater calls the provider directly and runs its policies before releasing the validated value.

## Planned budget enforcement

The proposed budget state lives in D1 with eventual consistency. Hard limits would run before invocation, while soft limits would emit warnings. The proposed records include provider, model, prompt hash, token count, and estimated cost. No such store or gate currently ships.
