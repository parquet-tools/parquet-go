# Contributing

Contributions are welcome. Please submit issues or pull requests.

## Local development

Run `make work` to generate a local, gitignored `go.work` that connects the root module, storage adapters, and examples. Targets such as `make all` and `make test` do this automatically. Run `make example` to build examples against the current checkout, including unreleased API changes. Run `make standalone-test` to test the library and storage adapters with `GOWORK=off` against the versions in their respective `go.mod` files.

Tests read their data files from `build/testdata`. `make test` and `make all` download them first. On a fresh checkout, run `make testdata` once before running `go test` directly.

The direct large-string size regression is opt-in because it allocates a 2 GiB string. On a 64-bit system with at least 3 GiB of available memory, run `PARQUET_GO_TEST_LARGE_ALLOC=1 go test ./internal/common -run '^TestStringFuncTable_MinMaxSizeLargeValue$' -count=1`. The test skips during ordinary runs and when `-short` is set.

Run `make check-docs` to check local links and run the README Quick Start in a temporary Go module against the current checkout. Both `make all` and CI run this check.

### Generating GitHub Pages

`make pages` generates the project's GitHub Pages content locally to `build/pages/`; it currently runs the single `make pages-coverage` target.

`make pages-coverage` collects coverage data and generates the chart. It checks out each day's latest commit, runs that commit's `make testdata` and `go test`, and appends results to `build/coverage.csv` (sorted chronologically). Days with no commits carry forward the previous day's coverage, and days before the first commit with non-zero coverage are skipped. It also writes the per-package HTML coverage report to `build/pages/coverage.html` and the README coverage badge to `build/pages/coverage.svg`.

```bash
make pages-coverage                                                     # last 7 completed UTC days (default)
make pages-coverage COLLECT_ARGS="--start 2021-05-01"                   # full history from a date
make pages-coverage COLLECT_ARGS="--start 2024-01-01 --end 2024-06-01"  # explicit range
```

The HTML chart needs no third-party modules. The companion PNG additionally requires Python's `matplotlib`, which is **not** installed automatically; without it that one file is skipped with a warning and the rest of the run still succeeds. Install it with whichever tool fits your environment:

```bash
# apt (Debian/Ubuntu)
sudo apt install python3-matplotlib

# Homebrew (macOS)
brew install python3 && pip3 install matplotlib

# virtualenv, any platform
python3 -m venv .venv && .venv/bin/pip install matplotlib && export PYTHON=$PWD/.venv/bin/python
```

The `github-pages` workflow runs the same target weekly and publishes the result to <https://parquet-tools.github.io/parquet-go/>. It seeds `build/coverage.csv` from the previously published copy so history accumulates across runs rather than living in the repository, falling back to [`coverage.csv` in the wiki](https://raw.githubusercontent.com/wiki/parquet-tools/parquet-go/coverage.csv) when nothing has been published yet. That wiki copy holds the history collected before the first deploy; once Pages has a copy it always wins, leaving the wiki file as a static backup.
