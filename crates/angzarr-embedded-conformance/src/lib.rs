//! Test-only: angzarr's coordinator-contract tier run against
//! angzarr-embedded's kernel. The tier's `.feature` files are the spec's,
//! read through the `angzarr-project` package (a dev-dependency, pinned by
//! Cargo.lock); the runner is `lib.test.rs`, and there is nothing to use
//! here.
//!
//! Every scenario is either bound, its steps run against the kernel, or
//! tagged ([`tags`](lib.test.rs)): a divergence (angzarr-embedded's
//! execution model differs from the spec here, deliberately), an
//! unsupported surface (angzarr-embedded has nothing of the kind), or
//! unbound (no binding yet). An untagged scenario that fails, or has a
//! step with no binding, fails the run; the tagged scenarios run apart,
//! and one that passes fails the run too, naming the tag that no longer
//! holds.

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
