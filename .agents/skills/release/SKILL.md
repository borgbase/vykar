---
name: release
description: "Cut a new vykar release: bump versions, tag, push, wait for CI, and draft release notes."
---

# vykar Release

Release workflow for vykar. The CI pipeline lives in `.github/workflows/release.yml` and triggers on any pushed `v*` tag. It builds the release binaries and then publishes a GitHub Release with the artifacts and SHA256 checksums. See `.github/workflows/` for the build matrix and the exact set of targets.

## Branches

- `main` is the dev line and tags everything: pre-releases (`-alpha.N`, `-beta.N`, `-rc.N`, which sort in that order and below the final release) and the stable release (`v0.32.0`). Right after a stable release, `main` moves to `0.<next>.0-alpha.0` (untagged), so its builds sort below every pre-release of that minor; after that it stays at the last tagged pre-release until the next bump.
- Do not create a branch for a release. Only when an older minor needs a patch after `main` has moved on, and the user asks for it, create `v<minor>` (e.g. `v30`) from its last stable tag and tag the patch releases (`v0.30.1`) there.
- Fixes land on `main` first and are backported with `git cherry-pick -x`. A backport never carries an on-disk or wire format change or a new `config` feature name.
- The release workflow marks a release "latest" (GitHub release and Docker `:latest`) only when its tag is the highest stable tag, so a patch on an older stable line does not take it from a newer one.

Confirm which branch you are on (`git branch --show-current`) and that the version you are about to tag belongs to it before going further.

## Steps

### 1. Pre-flight checks

Run `make pre-commit` first to catch formatting, clippy, and test issues before bumping versions. Fix any problems before proceeding.

### 2. Bump version

Bump in the commit you tag: `0.32.0-alpha.0` → `0.32.0-beta.1` (or `-alpha.1`, `-rc.1`) or → `0.32.0` on `main`; `0.30.0` → `0.30.1` on a patch branch. The only untagged bump is the move to the next `-alpha.0` after a stable release.

All nine crates inherit `version` from `[workspace.package]`, so there are only
two places to update:

- `Cargo.toml` — the `version` field under `[workspace.package]`
- `crates/vykar-gui/macos/Info.plist` (update both `CFBundleVersion` and `CFBundleShortVersionString`)

Run `cargo check` to regenerate `Cargo.lock` with the new versions, then
`(cd fuzz && cargo check --bins)` to regenerate `fuzz/Cargo.lock`: `fuzz/` is
excluded from the workspace and has its own lockfile, which also records the
vykar crate versions. Commit both lockfiles with the bump.

### 3. Commit, tag, and push

Commit the version bump (include any other pending changes that should ship). Create a git tag `v<version>` and push the current branch and that one tag. Pushing the tag triggers the release workflow. Do not use `--tags`: it pushes every local tag.

```
git add <changed files> && git commit -m "Bump version to <version>"
git tag v<version>
git push origin <branch> v<version>
```

After tagging a stable release on `main`, bump `main` to the next `0.<minor+1>.0-alpha.0` in an untagged commit.

### 4. Wait for the release workflow

Use the GitHub CLI to find the triggered workflow run and watch it until all jobs complete:

```
gh run list --limit 5
gh run watch <run-id> --exit-status
```

Once the build jobs finish, a `publish` job downloads the artifacts, generates SHA256 checksums, and creates the GitHub Release via `softprops/action-gh-release`.

### 5. Draft release notes

Review all commits since the previous tag on the same branch, so a stable patch's notes do not list dev work:

```
prev=$(git describe --tags --abbrev=0 v<version>^)
git log "$prev"..v<version> --oneline --no-merges
```

For the first stable release of a minor (`v0.32.0`), compare with the previous stable release (`v0.31.0`), not the last pre-release. Set `prev` by hand: `git describe` does not find `v0.31.0` from `main`, because it was tagged on a branch.

Categorize the changes into sections (e.g. Features, Performance, Bug Fixes, Infrastructure) and update the release:

```
gh release edit v<version> --notes "<release notes>"
```

Include an "Updating" section showing the install command (```curl -fsSL https://vykar.borgbase.com/install.sh | sh```) with a link to the [quickstart guide](https://vykar.borgbase.com/quickstart#install) for other install options. Do not add a downloads table: GitHub already lists the assets with their SHA256 digests on the release page.
