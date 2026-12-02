# Contributing to ash-domain

Thanks for your interest in contributing!

## Development

```sh
make ci
```

runs what CI runs: formatting, clippy, the docs build, the tests with all
features and with none, and `cargo deny` (install it with
`cargo install cargo-deny`). CI also runs `cargo semver-checks` against the
published crate, so a breaking change needs a matching version bump.

`make bench` runs the benchmarks; compare against a saved baseline with
`cargo bench --bench pipeline -- --save-baseline before` and then
`--baseline before`.

## Pull requests

- Keep changes focused; one logical change per PR.
- Add tests for new behaviour and bug fixes.
- Update `CHANGELOG.md` under **Unreleased** for user-visible changes.
- The code in `README.md` and `QUICKSTART.md` is mirrored in
  `tests/readme_example.rs` and `tests/quickstart.rs`. If you change one, change
  the other.

## Security issues

Do not report security problems in public issues. See [SECURITY.md](SECURITY.md).

## License

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in the work by you, as defined in the Apache-2.0 license, shall be
dual licensed as MIT OR Apache-2.0, without any additional terms or conditions.
