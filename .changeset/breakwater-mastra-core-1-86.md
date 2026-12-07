---
"@proofoftech/breakwater": minor
---

Require `@mastra/core` `1.86.0` exactly. This pre-1.0 breaking peer change takes Breakwater from 0.20.0 to 0.21.0. The Node.js runtime floor remains `22.13.0`.

Breaking: Guarded agents refuse `knowledge` and `scopes` at construction. Guarded `stream()` and `generate()` calls refuse request-context keys starting with `mastra__` or `__mastra_`, which core reserves for framework state.

Security: Guarded agents set `durable: false` so registration on a host with a durable execution engine cannot enable core's own snapshotting and recovery outside the guarded host. Flowsafe supplies the guarded durable execution path. The execution-entry inventory classifies core 1.86's agent surface under the guarded-handle contract.

Guarded agents install the `signal-render-compat` input processor on standard and durable loops. It preserves core 1.73's model-visible signal rendering on core 1.86 by rewriting outgoing prompt text; stored messages and streamed signal parts keep their raw contents. User signals without attributes keep their raw model input. The package exports `createSignalRenderCompatProcessor` for plain agents.

Migration: Upgrade `@mastra/core` to `1.86.0` and Breakwater to `0.21.0`. Remove `knowledge` and `scopes` from guarded-agent construction and reserved keys from caller contexts; pass thread and resource identifiers through `memory`. For a plain agent receiving Flowsafe signals, add `inputProcessors: [createSignalRenderCompatProcessor()]`, importing the factory from `@proofoftech/breakwater`. Guarded agents install it automatically.
