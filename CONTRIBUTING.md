# Contributing to Vykar

Thanks for your interest in contributing!

## How to contribute

1. **Open an issue first.** Before writing any code, please [open an issue](https://github.com/borgbase/vykar/issues) describing the bug or feature. This lets us discuss the approach before you invest time on a PR.

2. **PRs require an approved issue.** Pull requests are only accepted for issues that have been triaged and approved. If you open a PR without a corresponding issue, you'll be asked to create one first.

3. **Prefer detailed feature requests over PRs.** A well-written feature request — with motivation, use cases, and expected behavior — is often more valuable than a code contribution. It helps us design the feature to fit the project's architecture and long-term direction.

## AI-generated content

AI-assisted contributions are welcome, but they must meet the same quality bar as any other contribution: complete, tested, and ready to merge. Partial or rough drafts that need significant rework will be closed.

## Development

```bash
cargo build --release
cargo test
make pre-commit          # fmt-check + clippy + tests (slow tests skipped)
make pre-commit-full     # + doc-check + slow tests: what CI runs
```

### Git hooks

This project uses [prek](https://prek.j178.dev/) for git hooks. Run `prek install` once after cloning to install them.

- **pre-commit**: formatting, clippy, and file hygiene checks
- **pre-push**: test suite without the slow tests (CI runs them)

Individual targets (`fmt-check`, `lint`, `doc-check`, `test`, `test-all`) remain available for ad-hoc use.

### Dependency cooldown

`.cargo/config.toml` sets `registry.global-min-publish-age = "3 days"`, so `cargo update` and `cargo add` skip crate versions published less than three days ago. For an urgent security fix, bypass it for one command:

```bash
CARGO_RESOLVER_INCOMPATIBLE_PUBLISH_AGE=allow cargo update -p <crate>
```

### Nix users

If you use Nix with flakes, you can enter the development shell with:

```bash
nix develop
```

If you use [direnv](https://direnv.net/), add `use flake` to a local `.envrc` file for automatic shell activation.

See [AGENTS.md](AGENTS.md) for the full project structure and architecture overview.
