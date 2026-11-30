# Publish a reviewed plugin export

The Ando monorepo owns plugin source. Export its reviewed commit with
`packages/hermes-ando/export.py` and the existing approved MIT license, then
commit only that export to a new public release branch created from `main`,
preserving the reviewed CI files. Never copy private
repository history or a Hermes profile into this repository.

Push the reviewed export to `release/v<version>` to run **Validate and publish
plugin release**. The branch must match the manifest version. CI publishes a
beta GitHub release only after all validation passes; the tag points to the
exact public event commit, not a mutable branch or the private source SHA.
Manual runs on that release branch default to validation only; set `publish`
true to retry publication. Candidate code never runs in the default branch's
cache scope. No arbitrary commit input is accepted.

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
