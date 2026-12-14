# Pub/Sub test data helper

This standalone crate prepares the topics, subscriptions, and messages used by
`../pubsub.slt.serial`. Run it from the repository root:

```sh
cargo run --quiet --locked --manifest-path e2e_test/source_inline/pubsub/prepare-data/Cargo.toml -- create
cargo run --quiet --locked --manifest-path e2e_test/source_inline/pubsub/prepare-data/Cargo.toml -- publish
```

Commit `Cargo.lock` when updating dependencies. The initial lockfile was seeded
from the release-3.2 workspace lockfile to retain its existing `pin-project-lite`
version (0.2.16), which Cargo can use from a lockfile even after it is yanked.
This avoids resolving the single-file script's dependencies on every clean CI
worker and does not disable Cargo's minimum publish-age policy.
