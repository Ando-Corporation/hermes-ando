# Publish a reviewed plugin export

The Ando monorepo owns plugin source. Export its reviewed commit with
`packages/hermes-ando/export.py` and the existing approved MIT license, then
commit only that export to a new public release branch. Never copy private
repository history or a Hermes profile into this repository.

Run **Validate and publish plugin release** on `main` with the full public
commit SHA. Leave `publish` false for a dry run. Set it true to publish a beta
GitHub release after all validation passes. The tag points to that exact public
commit, not the workflow commit or the private source SHA.

The workflow verifies manifest provenance and hashes, builds a reproducible
allowlist-only archive, and tests the pinned Hermes v0.21.7/v0.22.2 source on
Linux and macOS with Python 3.14. Skips fail the run. Its focused dependencies
are a reproducible contract-test environment, not a full Hermes provider install.
The plugin validator's private-core-import caution remains visible. A live
installed-profile pilot and dependency installation through Hermes PM remain
separate release evidence; this workflow does not update catalog or invitation
pins or send workspace messages.

Only the final job has `contents: write`, using the repository's automatic
GitHub token. It runs no plugin/project code. Existing tags cannot move and
existing assets must match byte-for-byte; a rerun fills missing assets but
never overwrites a published asset. A failed validation publishes nothing.

Revert this workflow change to roll back automation. To withdraw a faulty beta,
remove its release from promotion and return install instructions to the prior
tested public SHA. Existing users should stop the gateway before reinstalling
that SHA and retain the private profile/SQLite state.
