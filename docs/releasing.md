# Release checklist

## Prepare

- Update the package version in `Cargo.toml` and the `cosmo` entry in `Cargo.lock`.
- Review changes since the previous release and update `CHANGELOG.md`, including compatibility changes and migration flags.
- Remove stale notices and check the README, examples, and installation instructions.
- Run `just ci` (formatting, Clippy, tests, and example validation).
- Run `cargo test --release --locked` with the declared minimum Rust version (currently 1.88.0).
- Check the optimized CLI's `--version` and run a fixture-backed conversion.
- Review representative benchmark results and their output-equivalence checks before making performance claims.

## Finalize on main

1. Replace the new changelog section's `Unreleased` date with the release date and change its comparison link's `main` endpoint to the new tag.
2. Commit that changelog finalization and verify the working tree is clean.
3. Merge the release changes and confirm CI passes on the intended main commit.
4. Fetch tags from the `github` remote and verify the new tag does not already exist. For v0.3.0, create an annotated tag on the verified main commit:

   ```sh
   git tag -a v0.3.0 -m "Cosmo 0.3.0"
   ```

5. Push main and the specific tag to the `github` remote. Verify the tag points to the tested release commit.
6. Create the hosted release using the changelog notes. Highlight that GeoParquet 2.0 is the new default and that `--geoparquet-version 1.1.0` retains compatibility with older readers.
7. If distributing binaries, build and smoke-test each supported platform, attach the archives and checksums, and check download/install instructions.

The GitHub Actions workflow checks pull requests and pushes to main; pushing a tag does not automatically publish a release or attach binaries. Publish releases on [GitHub](https://github.com/mvexel/cosmo/releases). crates.io publication is a separate step and is not part of the current documented installation flow.
