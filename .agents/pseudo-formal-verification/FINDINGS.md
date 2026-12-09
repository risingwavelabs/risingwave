# Hummock contract findings

This register records the focused min-epoch cutoff fix from the contract-verification handoff.

## LIMIT-HUMMOCK-TTL-001 Forward and reverse retention cutoffs

**Status:** fixed; iterator tests and full Clippy validation passed on December 8, 2026.

Reverse scans previously required `epoch > min_epoch`, whereas point reads and forward scans included equality. Reverse eligibility is now `min_epoch <= epoch <= read_epoch`, using the pure epoch. The upper bound and version/tombstone selection logic are preserved.

Both scan directions use the shared `is_epoch_visible` helper in [the iterator module](../../src/storage/src/hummock/iterator/mod.rs) to extract the pure epoch and check the inclusive bounds.

Source contracts and TTL field comments now describe the inclusive lower bound:

- [Forward iterator](../../src/storage/src/hummock/iterator/forward_user.rs)
- [Reverse iterator](../../src/storage/src/hummock/iterator/backward_user.rs)
- [Point reads and scan bound generation](../../src/storage/src/hummock/store/version.rs)

Regression coverage:

- The reverse `test_min_epoch` checks the exact cutoff key and includes it in the expected count.
- `test_min_epoch_forward_reverse` compares full keys and values in forward order with reversed reverse-scan results. It covers values below, at, and above the cutoff, including epoch zero; cutoff tombstones with older values; latest-version selection; inclusion at `read_epoch`; and exclusion above it.
- Reverse rewind and seek positioning, followed by advancement through the remaining keys, exercise boundary values and tombstones. The lower bounds also include the older values in separate runs to check tombstone suppression directly.

Validation:

- `cargo test -p risingwave_storage --lib hummock::iterator:: -- --nocapture`: 51 passed.
- `rustfmt --check --edition 2024 src/storage/src/hummock/iterator/backward_user.rs src/storage/src/hummock/iterator/forward_user.rs`: passed.
- `cargo clippy --all-targets --all-features`: passed with existing repository warnings.

After extracting `is_epoch_visible`, all 51 iterator tests and formatting checks passed again, along with `cargo clippy -p risingwave_storage --all-targets --all-features`.
