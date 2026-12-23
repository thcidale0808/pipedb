# Releasing

Releases cover the Rust crate in `rust/`. The Python package is not published.

Once it is on, a release is a merge:

1. On each push to `main`, [release-plz](https://release-plz.dev) opens or
   updates a pull request with the next version and `rust/CHANGELOG.md`. Both
   come from the [Conventional Commits](https://www.conventionalcommits.org/)
   that touch `rust/`, and `cargo-semver-checks` checks the library's API.
2. Merging that pull request publishes the crate to crates.io, tags
   `v<version>` and creates the GitHub release.
3. The same run builds binaries for Linux and macOS, on x86_64 and arm64,
   records their build provenance and attaches them to the release.

Anyone can check where a downloaded archive was built:

```bash
gh attestation verify pipedb-x86_64-unknown-linux-gnu.tar.gz --repo thcidale0808/pipedb
```

## Turning releases on

The release jobs are skipped until all of this is done.

1. **Licence and metadata.** The repository needs its `LICENSE` files, and
   `rust/Cargo.toml` needs `license`, `description` and `repository`.
   crates.io rejects a crate without the first two, and nothing should be
   published before there is a licence.
2. In `rust/Cargo.toml`, remove `publish = false`. In `rust/deny.toml`, remove
   `private = { ignore = true }`, and allow the licence if it is not listed.
3. Publish the first version by hand, because crates.io only accepts trusted
   publishing for a crate that already exists:
   `cargo publish --manifest-path rust/Cargo.toml`. Then tag that commit
   `v0.1.0` and push the tag.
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
