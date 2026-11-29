// SPDX-License-Identifier: Apache-2.0

/** Audit identity of a compiled policy bundle. */
export interface PolicyBundleMetadata {
  readonly id: string;
  readonly version: string;
  /** SHA-256 of the declarations and host-supplied implementation IDs and versions. */
  readonly hash: string;
}

/**
 * A reusable, immutable policy selection returned by `compilePolicyBundle`.
 * The hash covers declarative configuration and host-supplied identities.
 * It does not attest evaluator or store code.
 */
export interface PolicyBundle extends PolicyBundleMetadata {
  readonly issuedAt: string;
}

/** @internal */
export function policyBundleMetadata({
  id,
  version,
  hash,
}: PolicyBundle): PolicyBundleMetadata {
  return Object.freeze({ id, version, hash });
}
