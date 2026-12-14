# Changelog

All notable changes to the Rabbit BigQuery Job Optimizer Airflow plugin will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.2.0] - 2026-12-04

### Added
- **Airflow 3 support.** The same package now supports Airflow 3.1 – 3.4 next to Airflow 2.9 – 2.11,
  with the same behaviour and configuration. The plugin imports from the Airflow Task SDK
  (`airflow.sdk`) on Airflow 3, so its own imports no longer log deprecation warnings there.
  Airflow 3.0 is not supported: with the Google provider it pins, deferrable BigQuery tasks hang
  even without the plugin. Airflow 3.4 needs Python 3.11 or newer.
- **End-to-end test.** CI now runs a real Airflow (scheduler, triggerer, and on Airflow 3 the API
  server and DAG processor) on every supported Airflow version, executing a DAG against a fake
  BigQuery and a fake Rabbit API and checking each task's state and submitted jobs. Run it locally
  with `bq-job-optimizer-airflow/run_tests.sh` or, for any Airflow version, `./test_in_docker.sh`.

### Fixed
- On Airflow 3, a missing `rabbit_bq_optimizer_config` variable raised an error the plugin did not
  catch, so the BigQuery task failed instead of running unoptimized. Any error while loading the
  configuration now falls back to the original job.
- The source distribution on PyPI can be installed: it now includes the README that
  `setup.py` reads. Installs from the wheel were not affected.

### Changed
- The source folder is renamed from `bq-job-optimizer-airflow-2` to `bq-job-optimizer-airflow`. The
  PyPI package name and the module name are unchanged; only "copy into `plugins/`" installs that
  reference the folder path need the new path.
- Python 3.9 or newer is required (was 3.8, which was never tested and is end-of-life). PyPI now
  lists the supported Python versions, 3.9 – 3.13.

## [1.1.6] - 2026-11-25

### Added
- **Routing retry.** When a job that Rabbit moved to on-demand (reservation `none`, a pool billing
  project, or a statement-level rewrite) is accepted by BigQuery and then fails on an
  on-demand-only limit, `BigQueryInsertJobOperator` now runs it once more with the original
  configuration, so the task succeeds where it would have without Rabbit. Covered errors: custom
  query-usage quota (`Custom quota exceeded`, including the `invalidQuery` a script parent reports)
  and `billingTierLimitExceeded`. Works for deferrable and non-deferrable operators. Other errors
  and jobs Rabbit did not move are not retried, and a failed retry surfaces without a second
  retry. The retried job is labelled `rabbit-routing-retry: applied`. A script is retried only if
  no statement before the failure changed persistent data for good (checked by listing its child
  jobs): each statement that succeeded must be a `SELECT`, a write to a script `TEMP` table, or a
  DML statement in a transaction that did not commit (rolled back on failure or explicitly).
  Otherwise, for scripts in a session, or if the check cannot be made, the original error
  surfaces as before. Previously the plugin only fell back
  when the optimized *submit* raised, so these failures repeated on every Airflow retry.

## [1.1.5] - 2026-10-16

### Changed
- Verified compatibility with Airflow 2.10 and 2.11, including `apache-airflow-providers-google` up to 20.x. Airflow 2.9 remains supported.

### Fixed
- Fail fast with a clear error when the `rabbit_api` connection password contains non-ASCII
  characters (e.g. a garbled copy-paste). Previously this surfaced as an opaque
  `UnicodeEncodeError: 'latin-1' codec can't encode characters` from deep inside the HTTP stack
  when the key was sent as a request header.

### Documentation
- Document the `statement_level` config field in the package README (config-field list and CLI example). The feature shipped in 1.1.3 (dry-run–guarded per-statement routing) but was only mentioned in the repo-root README, not the PyPI/package README.

## [1.1.4] - 2026-08-12

### Changed
- When `debug` is `true`, successful optimizer calls also log the full job-optimizer API response as JSON at INFO (in addition to fail-open traceback logging).

## [1.1.3] - 2026-08-04

### Added
- **Dry-run guard for statement-level rewrites.** When the optimizer rewrites the query text
  (statement-level routing), the plugin now dry-runs the rewrite with the customer's own BigQuery
  credentials before submitting. If the dry-run fails, it submits the original job instead — worst case
  is a missed optimization, never a broken job. Whole-job reservation changes (query text unchanged) are
  not dry-run.
- **Client identity header.** Sends `x-rabbit-client: rabbit-bq-optimizer-airflow-plugin/<version> …` on
  every optimizer request (requires `rabbit-bq-job-optimizer>=0.1.19`) so optimizer-side diagnostics can
  attribute traffic per client and version.

## [1.1.2] - 2026-07-30

### Added
- Optional `debug` field on `rabbit_bq_optimizer_config`. When `true`, fail-open paths log a full traceback (`exc_info`).
- Fail-open warnings include safe diagnostic context: selected config fields and a masked Rabbit API key (first/last 3 characters + length).

## [1.1.0] - 2026-06-30

### Added
- Optional `dag_whitelist` field on `rabbit_bq_optimizer_config` — when set to a list of DAG IDs, only BigQuery jobs from those DAGs are optimized; all others pass through unmodified. Omitting the field (or `null`) optimizes every DAG (backward compatible); an explicit empty list (`[]`) whitelists nothing and disables optimization for all DAGs. A non-list value or an undeterminable current DAG falls back to the original job as a safe default.

## [1.0.1] - 2026-06-26

### Added
- `enabled` field on `rabbit_bq_optimizer_config` — optimization runs only when `"enabled": true` is set explicitly; otherwise jobs bypass the optimizer (no API call). Checked at the hook boundary before each optimize call (no restart required).

## [1.0.0] - 2026-06-24

### Added
- PyPI package `rabbit-bq-optimizer-airflow-plugin` with Airflow plugin entry point (no manual copy to `plugins/`).
- Pass resolved source `project_id` to the optimizer API for pool billing routing.

### Changed
- Pool billing routing for `BigQueryInsertJobOperator` via operator hook bridge.
- Empty or missing `reservation_ids` in config defaults to `[]` instead of skipping optimization.
