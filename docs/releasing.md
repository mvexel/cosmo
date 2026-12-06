# Release checklist

## Prepare

- Update the package version in `Cargo.toml` and the `cosmo` entry in `Cargo.lock`.
- Review changes since the previous release and update `CHANGELOG.md`, including compatibility changes and migration flags. Every user-visible change is listed once, under Added, Changed, Fixed, Removed or Performance; entries that change default output are marked **BREAKING** or **Output change** and name the option that gives the earlier behaviour, where there is one.
- Check `README.md` and `docs/` against `cosmo --help`, `cosmo convert --help`, `cosmo validate --help` and `cosmo index-nodes --help`, and `docs/service-contract.md` against a real `completed` record and manifest.
- Remove stale notices and check the README, examples, and installation instructions.
- Run `just ci` (formatting, Clippy, tests, and example validation).
- Run `cargo test --release --locked` with the declared minimum Rust version (currently 1.88.0).
- Check the optimized CLI's `--version` and run a fixture-backed conversion.
- Measure the release against the previous one as described under "Adding a release" in `docs/performance.md`, add its section there, and put the raw results in `docs/benchmarks/<version>/` (rename `docs/benchmarks/unreleased/` and update the links to it). Make no performance claim elsewhere that this document does not support.

## Finalize on main

1. Rename the changelog's `Unreleased` section to the new version with the release date and change its comparison link's `main` endpoint to the new tag. (After the release, start a new empty `Unreleased` section with a link comparing the new tag to `main`.)
2. Commit that changelog finalization and verify the working tree is clean.
3. Merge the release changes and confirm CI passes on the intended main commit.
4. Fetch tags from the `github` remote and verify the new tag does not already exist. Create an annotated tag on the verified main commit, for example for v0.3.0:

   ```sh
   git tag -a v0.3.0 -m "Cosmo 0.3.0"
   ```

5. Push main and the specific tag to the `github` remote. Verify the tag points to the tested release commit.
6. Create the hosted release using the changelog notes. Lead with the entries marked **BREAKING** or **Output change** and the options that give the earlier behaviour (for 0.3.0: GeoParquet 2.0 as the new default and `--geoparquet-version 1.1.0` for older readers).
7. If distributing binaries, build and smoke-test each supported platform, attach the archives and checksums, and check download/install instructions.

The GitHub Actions workflow checks pull requests and pushes to main; pushing a tag does not automatically publish a release or attach binaries. Publish releases on [GitHub](https://github.com/mvexel/cosmo/releases). crates.io publication is a separate step and is not part of the current documented installation flow.
