# Releasing

Releases cover the `pipedb` crate.

Once it is on, a release is a merge. Nothing is published unless [CI](ci.md)
passed on that commit of `main`, with `macOS (arm64)` itself green; an Intel
fallback pass is not enough. If it did not, re-run CI there and then the
release.

1. On each push to `main`, [release-plz](https://release-plz.dev) opens or
   updates a pull request with the next version and `CHANGELOG.md`. Both
   come from the [Conventional Commits](https://www.conventionalcommits.org/)
   that change the crate's files, and `cargo-semver-checks` checks the
   library's API. Fold the hand-written `Unreleased` lines into the new
   version there before merging.
2. **Squash merge** that pull request, never with a merge commit. This publishes
   the crate to crates.io, tags `v<version>` and creates the GitHub release.
3. The same run builds binaries for Linux and macOS, on x86_64 and arm64,
   records their build provenance and attaches them to the release.

With a merge commit, release-plz would publish the pull request's last commit,
which is not the one CI passed on `main`, so the release stops before
publishing. That version then has to be published by hand, as the first one is
below, from a commit of `main` that passed CI.

Anyone can check where a downloaded archive was built:

```bash
gh attestation verify pipedb-x86_64-unknown-linux-gnu.tar.gz --repo thcidale0808/pipedb
```

## Turning releases on

Publishing, tagging and the release pull request are skipped until all of this
is done. The Binaries workflow is not gated by it: it builds on pull requests
that change it or the Cargo manifest or lock file, and a manual run attaches
binaries to the existing release of the tag it runs on.

If a release has no binaries, or only some, run it again on that tag:

```bash
gh workflow run binaries.yml --ref v0.2.0 -f tag=v0.2.0
```

Without `--ref` the run is on `main`, and the build provenance would name the
wrong commit, so it stops unless `main` is still at the tag.

1. **Licence and metadata.** The repository needs its `LICENSE` files, and
   `Cargo.toml` needs `license`, `description` and `repository`.
   crates.io rejects a crate without the first two, and nothing should be
   published before there is a licence.
2. In `Cargo.toml`, remove `publish = false`. In `deny.toml`, remove
   `private = { ignore = true }`, and allow the licence if it is not listed.
3. Publish the first version by hand, because crates.io only accepts trusted
   publishing for a crate that already exists:

   1. Write its changelog, and commit `CHANGELOG.md` to `main` with the
      changes from step 2. release-plz puts the new version's section directly
      under `## [Unreleased]`, so the lines written by hand end up inside it:
      merge them into its lists first.

      ```bash
      release-plz update --config release-plz.toml
      ```

   2. From that commit on `main`, check CI, then publish, tag and create the
      GitHub release:

      ```bash
      .github/scripts/require_ci.sh "$(git rev-parse HEAD)"
      cargo publish
      git tag v0.1.0
      git push origin v0.1.0
      gh release create v0.1.0 --verify-tag --title v0.1.0 --generate-notes
      ```

   3. Attach the binaries, which needs the release to exist:

      ```bash
      gh workflow run binaries.yml --ref v0.1.0 -f tag=v0.1.0
      ```

4. On crates.io, under the crate's Settings, add a trusted publisher:
   repository `thcidale0808/pipedb`, workflow `release.yml`, environment
   `release`.
5. In the GitHub repository settings:
   - Environments: create `release`, limited to the `main` branch.
   - Actions → General: allow GitHub Actions to create pull requests.
   - Secrets and variables → Actions: add the variable `RELEASE_ENABLED` with
     the value `true`.
6. Recommended: add the secret `RELEASE_PLZ_TOKEN`, a fine-grained token for
   this repository with write access to contents and pull requests. Without
   it, CI does not start on the release pull request until you close and
   reopen it.

## Protecting `main`

Add a branch ruleset for `main` that requires a pull request and the status
check `CI passed`. It also stops a release from skipping the checks.
