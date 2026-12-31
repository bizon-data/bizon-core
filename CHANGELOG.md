# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Security

- Require `pyarrow>=26.0.1`, which bundles a patched Brotli decoder (CVE-2026-111497, critical: out-of-bounds write
  when decompressing a crafted stream).

### Removed

- **Python 3.10 is no longer supported.** No patched pyarrow exists for it. `requires-python` is now `>=3.11`; on
  Python 3.10, pip keeps installing the last release that supported it, which stays exposed to the CVE above.

## [0.7.5] - 2026-12-30

### Fixed

- A batch run whose write buffer was empty at the end (`buffer_size: 0`, or a last iteration larger than
  `buffer_size`) reported success without publishing: the rows stayed in the staging table and the job stayed
  `running`. All batch destinations were affected. Such runs are now published.
- An incremental job left `running` with every record staged failed each following run with "cannot be resumed".
  The next run now publishes the staged rows and completes the job, including jobs left behind by the bug above.
- The job was marked `succeeded` before `finalize()`, so a failed publication (including a failed final load with
  `async_load`) was not retried. It is now marked `succeeded` once published.
- `bigquery` with `async_load`: an oversized iteration recorded its cursor before the loads preceding it had
  landed, so a run resumed after one of them failed would have skipped its rows.
- `file`: a full refresh published the rows left in the temp file by an earlier interrupted run.
- A run hung forever when the destination failed while the producer was waiting for space in a full Python
  queue (`queue.max_size`): nothing emptied the queue anymore and the wait ignored the stop event. The run now
  ends with the destination error and a non-zero exit code, and the next one resumes from the last written batch.
- The thread runner did not stop the producer when the consumer raised (e.g. the destination could not be
  created), which left it blocked on a full queue as well.

## [0.7.4] - 2026-12-18

### Added

- `engine.backend.config.reservation` (BigQuery backend): runs the backend's state queries in a named
  reservation instead of the project's assigned one. On a saturated shared reservation, these small
  queries queued for minutes each and pushed runs past their deadline.

## [0.7.3] - 2026-12-18

### Fixed

- The Python queue retried a full queue (producer side) and an empty queue (consumer side) by calling
  itself, so a consumer stalled for ~1000 polls (several minutes, e.g. on a slow BigQuery load) failed the
  run with `RecursionError: maximum recursion depth exceeded`. Both now poll in a loop.

## [0.7.2] - 2026-12-07

### Fixed

- A batch run crashed with `ValueError: max() iterable argument is empty` on the first iteration after
  an oversized one (larger than `buffer_size`) that followed buffered records: the flush before the
  oversized write left the buffer's timestamps empty, which the ripeness log and `is_ripe` did not handle.

### Security

- Upgrade vulnerable runtime, optional connector, test, and development dependencies,
  including the certificate trust bundle, and refresh the lockfile.
- Add weekly Dependabot updates, dependency audits and review, CodeQL scanning,
  and enforced lint/format checks in CI. Pin workflow actions to commit hashes.

### Changed

- Declare the actual supported Python range as 3.10-3.14 and test every minor version.
  Full development tooling requires Python 3.11 or newer.
- Upgrade pytest and replace the legacy lazy-fixture plugin with pytest-lazy-fixtures.

## [0.7.1] - 2026-10-27

### Added

- **40 new source connectors**, each running in production before landing here: airtable, anthropic, ashby,
  bing_ads, buildbetter, calendly, chargebee, circle, cloudflare_ai_gateway, contrast_io, customerio, deel,
  exchange_rates, github, gong, google_ads, harness_fme, lattice, linear, linkedin_ads, metabase, nops,
  noticeable, openai, openai_ads, partnerstack, posthog, rippling, rootly, slack, spotdraft, storeleads,
  stripe, tipalti, tropic, twilio, typeform, vitally, webflow, wistia. Each ships an example config under
  `config/`. Sources that read non-2xx bodies default `raise_for_status: false`, and a few tune their retry
  list or read timeout; none overrides `get_session()`.
- **A partial `source.http` block is merged over the connector's own default**, so tuning one key (say the
  timeout) no longer silently resets a connector's `raise_for_status: false` or retry list.
- **New extras**: `github` (PyJWT, cryptography) and `spotdraft` (PyMuPDF, AGPL-3.0, capped below 2.0).
- **`bizon.source.graphql`**: a shared GraphQL transport for sources: bounded-retry POST, a same-cursor
  page-size shrink ladder, and an optional probe that skips index entries the API can no longer resolve.
- **hubspot**:
  - New streams: `*_search` incremental streams that page by id past the 10k search cap, and a generic
    `custom_object` stream driven by `object_type`.
  - Also new: owners, archived objects, associations, v1 `email_events` / `form_submissions`,
    `engagements_emails`, `contacts_merged_audit` and the simple v3 streams.
  - `HubSpotObjectsSource` now implements `get_records_after`, so `sync_mode: incremental` on
    `contacts`/`companies`/`deals` is actually incremental.
  - Opt-in `max_requests_per_second` for apps whose rate budget is shared.
- **notion**:
  - Recursive child database and page discovery from `page_ids` (`full_recursive_search`).
  - A `start_date` created-time filter, AND-ed with any per-database filter.
  - `notion_database_ids` / `notion_page_ids` / `notion_database_filters` are accepted as aliases.
- **sana_ai**: `report_job_max_wait_seconds` (default 600).
- **gsheets**: `request_max_time_seconds` (default 300).

### Fixed

- **The thread runner hung when the producer raised** instead of returning a status (for example in
  `get_source()`). It never sent a termination signal, so the consumer blocked on `queue.get()` forever and
  the run sat until the pod deadline. The consumer now polls the queue with a timeout and honours the stop
  event, which the runner sets when the producer raises; this also makes the process runner's stop effective.
  A producer that *returns* a failure is still left to drain without publishing, as since 0.5.4.
- **The thread runner logged every producer result as a success**: `if result_producer.SUCCESS:` tested the
  enum member, which is always truthy.
- **hubspot**: the last page of a list was dropped, because `parse_response` returned a tuple rather than a
  `SourceIteration`. Also fixed:
  - GETs sent a `"null"` body;
  - `associations=` was sent even when empty;
  - requests had no timeout;
  - a token that expired mid-run failed the run (it is now refreshed and the request replayed once).
- **sana_ai**: a failed report job was polled forever. It now raises, as does a job still pending after
  `report_job_max_wait_seconds`. Requests also get a timeout and a retry on 429/5xx.
- **gsheets**: transient 408/429/5xx and network errors from gspread failed the run. Every call now
  retries with exponential backoff. `check_connection` returns the error instead of raising, and a 403
  names the account the sheet must be shared with.
- **notion**: requests had no timeout.
- **`Session.call`** raised a `JSONDecodeError` instead of the `HTTPError` when an error body was not JSON.

## [0.7.0] - 2026-10-27

### Changed

- **A source that sets no `source.http` block now gets the `http` defaults instead of the legacy policy.**
  This applies only to sources that do not override `get_session()`. They now:
  - time out after `(10, 60)` seconds instead of never;
  - retry 429, 5xx and Cloudflare 52x responses without needing a `Retry-After`;
  - raise a `requests.HTTPError` once retries run out.
  A source that relied on a 5xx failing fast, or on waiting indefinitely, should set `source.http`.
- **Every source session gets a default timeout and retries truncated bodies, whoever built it.** Most
  `get_session()` overrides return a plain `requests.Session`, so this is applied where the engine stores
  the session (`AbstractSource.__init__`), by wrapping the instance's `request`. bizon's own `Session` does
  the same natively, and is not wrapped twice.
  - A request that passes no `timeout` gets `(10, 300)`. The read timeout bounds an idle socket, not the
    whole request, so it only fires on a stalled connection. An explicit `timeout=` still wins, and
    `source.http` keeps its `(10, 60)`.
  - A body cut off mid-read (`ChunkedEncodingError`, urllib3 `ProtocolError`) is retried up to 3 times
    with backoff, for non-stream requests whose method the mounted retry policy allows (GET and POST when
    the adapter has none). urllib3's `Retry` cannot do this, because it returns before the body is read.
  - The adapters, retry policy and hooks of an overridden session are untouched: a source that inspects
    4xx/5xx responses itself sees them exactly as before.
- **`source.http` set on a source that overrides `get_session()` warns only when the block is explicitly
  set.** A config class that defaults `http` no longer triggers it.

### Added

- **`job_timeout_seconds` on the `bigquery` destination, 600 by default.** Load and copy jobs are waited on
  for at most that long, then cancelled (best effort) and the stream fails with a `TimeoutError`. A
  stalled BigQuery job used to block the run until its pod deadline killed it, which left no stream error
  and no `stream_retries` budget. `null` waits forever, as before.

### Fixed

- **A custom source using `from __future__ import annotations` failed to validate its config.**
  `source_file_path` modules were executed without being registered in `sys.modules`, so pydantic could
  not resolve a string annotation naming a type from the same file. The module is now registered as
  `bizon_custom_source_<source>_<path hash>` before it runs, which also lets a forked worker pickle its
  functions. It is also loaded once instead of once per class in the file.

## [0.6.4] - 2026-10-08

### Added

- **Python 3.13 and 3.14 are supported.** `requires-python` now allows up to 3.14. CI tests 3.10, 3.12,
  3.13 and 3.14. No dependency pin changed.

### Fixed

- **`--runner process` did not run at all.** The producer and consumer were submitted without their stop
  events, so both workers died with a `TypeError`. The runner returned `True` instead of a `RunnerStatus`,
  so `bizon run` then crashed on `result.is_success`. It now matches the thread runner:
  - it returns a `RunnerStatus` with the job id, so `--result-json` works;
  - a consumer that fails stops the producer, and a producer that raises stops the consumer;
  - it uses at least two workers, so the consumer cannot queue behind a producer blocked on a full queue;
  - worker processes log at the configured level;
  - workers start with `spawn` on every platform, because forking a process that runs other threads
    can deadlock the child (which is why Python 3.14 stopped defaulting to fork on Linux).

## [0.6.3] - 2026-10-08

### Added

- **`engine.queue.config.max_bytes` bounds the queue by memory, not only by record count.** The
  producer pauses once the queued iterations take about that many bytes, estimated from the average
  size of the iterations produced so far. Unset by default.
- **Incremental sources can persist their own state.** `SourceIteration.next_state` is saved to
  `stream_jobs.incremental_state`, a column that has always existed but was never written, so no
  migration is needed. The next run receives it as `source_state.state`. The last non-None value of a run
  is kept, and only if the job succeeds. A run that emits none carries the previous state forward. A reset
  starts from an empty state.
- **`SourceIncrementalState.run_started_at`** is the current job's `created_at`, which is stable across
  resumes. It is exactly the `last_run` the next run will receive, so using it as the window's upper bound
  makes consecutive windows tile with no gap.
- **Opt-in HTTP policy for sources: `source.http`.**
  - The block sets a default timeout, retries 5xx and Cloudflare 52x responses even without a
    `Retry-After`, and caps how long a `Retry-After` can make the run sleep.
  - Exhausted retries raise a `requests.HTTPError` carrying the last response, not a `RetryError`.
  - Without the block nothing changes.
- **`AbstractSource.get_retry_policy()`** lets a source tune retries without overriding
  `get_session()`, so it keeps the default session and its `raise_for_status` hook.
- **A warning when `source.http` is set on a source that overrides `get_session()`.** The block has no
  effect there.
- **`bizon config validate <config>` checks a config without running anything.**
  - It validates the engine schema, the stream name and the source's own config class.
  - Errors exit non-zero; `--strict` makes warnings exit non-zero too.
  - `--skip-references` validates without resolving secrets, for CI.
- **Unknown `source:` keys now log a warning.** Previously they were dropped silently and the run fell
  back to defaults, typically after a typo or a key that belongs under `destination.config`. Source
  config classes declared with `extra="allow"` are exempt.
- **`bizon run --result-json <path>` writes the run's outcome as JSON.**
  - It records `status`, a `failure_class` and the job id, plus the records written, the duration and
    the first logged error.
  - The failure classes are `config`, `source`, `destination`, `backend`, `queue`, `transform`,
    `stream`, `killed` and `unknown`.
  - The file reads `running` until the run ends, so a process killed from outside leaves that behind
    instead of a stale outcome.
  - The exit code is unchanged.
- **Optional top-level `id:`, a stable identity for a pipeline's backend state** (jobs, cursors,
  resets). It defaults to `name`, so existing pipelines keep their state. With `id` set, `name` is
  purely cosmetic and can be renamed freely.

### Changed

- **OAuth2 tokens are refreshed shortly before they expire, not after.** A request sent in the last
  moments of a token's lifetime could reach the API after the token expired and get a 401. The default
  margin is 10% of the token's lifetime, at most 60 seconds. Set it with `expiry_skew_seconds` on
  `Oauth2AuthParams`, or override `get_expiry_skew_seconds()`.
- **An iteration larger than the destination's `buffer_size` is written in buffer-sized chunks**
  instead of failing the run with `Records size ... is greater than buffer size`.
  - The iteration gets a single destination cursor, written only once every chunk has landed. A crash
    midway therefore resumes from the previous iteration and re-writes the chunks, which is
    at-least-once. It does not skip the rest of the iteration.
- **`source_state.last_run` is now timezone-aware UTC.** It used to be naive, as read back from the
  backend. `.timestamp()` callers are unaffected on UTC hosts. `isoformat()` callers now get a `+00:00`
  suffix, and comparing it with a naive datetime raises `TypeError`.

### Deprecated

- **`source.reset: true` in a config file.** It resets on every run until someone removes it. It still
  works, but `bizon run` and `bizon config validate` now warn. Use `bizon run --reset` or
  `bizon stream reset <config>` instead.

### Fixed

- **Token auth with an empty `auth_method` sent the token with a leading space**, which `requests`
  rejects with `InvalidHeader`. Bare keys in a custom header (`auth_header: x-api-key`, `auth_method: ""`)
  now work.

## [0.6.2] - 2026-10-05

### Fixed

- **A failed buffer flush was dropped silently and the run carried on.** The batch `bigquery` destination
  returns `(False, error)` when a load job fails. The engine wrote a failed cursor, emptied the buffer anyway
  and kept going. Later flushes then wrote success cursors past the lost iterations, so a resumed run never
  re-fetched them. On the last flush, `finalize()` still published, so a full refresh replaced the table
  with a partial one. A failed `write_records()` now raises `DestinationWriteError`, so the run fails and
  does not publish.
- **A GCS buffer file that failed to delete failed the flush after its rows had landed.** The rows were
  already in BigQuery, so a resumed run loaded them a second time. A failed delete is now logged as a
  warning.
- **Default timestamps were frozen at import time.** These now default to the time each object is created:
  - `SourceRecord.timestamp` (when the source sets none)
  - `QueueMessage.extracted_at`
  - the backend's `created_at` columns

  Before, every record and cursor in a long-lived process shared one timestamp. That included `stream_jobs.created_at`, which incremental syncs use as their watermark.
- Destination write errors in the consumer are now logged with their traceback.

## [0.6.1] - 2026-10-02

### Fixed

- **Records carrying `bytes` values raised `TypeError: Object of type bytes is not JSON serializable`.** Since
  0.6.0 serializes with `orjson`, a raw `bytes`/`bytearray` value (e.g. an Avro `bytes` field such as
  Debezium's `VariableScaleDecimal.value`) failed `source_records_to_df()`. In `stream` mode nothing caught
  it, so the pipeline crashed and restarted on the same uncommitted message. Such values are decoded as
  UTF-8 again, as `simplejson` did up to 0.5.5; bytes that are not valid UTF-8 still raise, as before.

## [0.6.0] - 2026-10-02

### Changed

- **Per-record hot path: ~2x engine throughput, ~20x faster Storage Write API serialization.** Profiling the
  pipeline end to end showed that most per-record CPU was Python glue rather than I/O: `uuid4()` per row
  (a `urandom` syscall and GIL re-acquire each), `json.dumps` per record in `queue.put`, and the pure-Python
  `ParseDict` the `bigquery_streaming_v2` destination ran on every row (six regex searches per field).
  - `transform_to_df_destination_records` draws one `token_hex` for the whole frame and broadcasts the two
    timestamps with `pl.lit`. `_bizon_id` stays a 32-char hex string; `_bizon_loaded_at` is now the same
    instant for every row of a flush instead of drifting by microseconds across it. An empty frame now keeps
    the destination schema instead of `Null` dtypes.
  - `queue.put` and the stream runner share one `source_records_to_df()` that serializes with `orjson`
    straight into a polars `Binary` column. `_source_data` is therefore compact JSON (`{"a":1}` rather than
    `{"a": 1}`); consumers parsing it are unaffected. Payloads containing `datetime` values are now
    serialized as RFC 3339 strings instead of raising `TypeError`; non-string dict keys are still
    stringified, and `Decimal` values (Avro decimals) are still written as exact JSON numbers.
    `simplejson` is no longer a dependency.
  - `bigquery_streaming_v2.to_protobuf_serialization` builds the row message with keyword arguments and
    only falls back to `ParseDict` when that fails (numeric strings, unknown fields), so the bytes sent and
    the errors raised are unchanged.
  - `bigquery_streaming_v2.batch()` sizes rows by their serialized length rather than
    `len(str(bytes))`, which inflated every non-printable byte to four characters: append requests were
    closing 18-28% early and rows between 2 MB and 8 MB were misrouted through the large-row load job. A
    large row no longer forces the streaming batch before it to flush.

  Measured on 1 KB records: 26.9 to 12.1 us/record through the engine, 51.5 to ~2 us/row for v2
  serialization (1,600 to ~10 us/row at 50 KB). Verified on a live setup against BigQuery with
  `bigquery`, `bigquery_streaming_v2` and `bigquery_streaming_v2` + `unnest`.

### Fixed

- **`bigquery_streaming_v2` could not publish a table partitioned by ingestion time.** With `unnest: true`
  and no `time_partitioning.field` (the documented fallback), a `full_refresh` finalize ran
  `CREATE OR REPLACE TABLE ... PARTITION BY _PARTITIONDATE AS SELECT *`, which BigQuery rejects with
  `Unrecognized name: _PARTITIONDATE`, and an `incremental` finalize ran `INSERT INTO ... SELECT *`, which
  BigQuery refuses on ingestion-time partitioned tables ("Omitting INSERT target column list is
  unsupported"). Neither can be expressed in a CTAS, so an ingestion-time full refresh now ensures the
  main table, `TRUNCATE`s it and `INSERT`s from the staging table by column name; the table is empty
  between the two statements rather than swapped atomically. The incremental append names its columns in
  every case. Column-partitioned tables keep the atomic CTAS path. `stream` mode, which never finalizes,
  is unaffected.
- **`bigquery_streaming_v2` stored large rows' JSON columns as JSON strings.** Rows over 8 MB bypass the
  Storage Write API and go through a load job after `MessageToDict`, which hands back JSON-typed columns
  (`_source_data` without `unnest`, any `JSON` column with it) as the string the proto carried. Loaded into
  a `JSON` column, BigQuery kept the string scalar, so `JSON_VALUE(_source_data, '$.x')` returned NULL for
  exactly those rows. JSON columns are parsed back before the load.

## [0.5.5] - 2026-09-21

### Added

- **The BigQuery backend can create its own dataset: `create_schema` (+ `schema_location`) under `engine.backend.config`.** A pipeline pointed at a dataset that does not exist could not bootstrap itself at all, even with `create_dataset: true` on the destination. `AbstractRunner.init_job` runs `backend.check_prerequisites()` first, and its schema check hard-raised; the destination code that honours `create_dataset` only runs later, inside the consumer, so on a missing dataset it was unreachable. This matters because the backend and the destination routinely share one dataset — the four state tables live alongside the data — which is exactly the case `create_dataset` looked like it covered and did not.

  `create_schema` defaults to `false`, so nothing changes for an existing config; a missing dataset still raises, now with a message that names the flag. The flag is BigQuery-only: on Postgres the state tables are created in the connection's `search_path`, not in `schema_name`, so creating that schema would not be where they land.

  `schema_location` sets the location of the dataset being created **and** of the backend's query jobs. BigQuery cannot move a dataset afterwards, so the run that creates one logs a warning naming the location. Left unset it keeps BigQuery's own default — and when the backend and destination share a dataset and both create flags are on, it is inherited from `destination.dataset_location`.

  A config that asks for `create_dataset: true` on a dataset the backend also uses, without `create_schema`, is now rejected at validation rather than at minute zero of the run. Conflicting locations only warn: the dataset is usually already there, in which case both settings are inert.

### Fixed

- **The BigQuery backend config silently discarded every BigQuery-only field.** `BigQuerySQLAlchemyConfig` declared `config: SQLAlchemyConfigDetails` instead of `BigQueryConfigDetails`, so pydantic validated `service_account_key` away without an error and `_get_engine_bigquery` guarded it behind a `hasattr` that was always false. Nothing authenticated with it, ever.

  The annotation is fixed, but **`service_account_key` is still ignored** — honouring it now would move pipelines off the Application Default Credentials they have actually been running on, in a patch release, and the field is a JSON string where `credentials_info` wants a mapping. It logs a warning when set instead of vanishing. Making it work is a follow-up.

- **The backend block in README and six shipped example configs did not parse.** `README.md` used `schema_name:` where the field's alias is `schema` (`Field required [schema]`), and put `syncCursorInDBEvery` next to `config:` rather than inside it, where it is silently ignored; six `*.example.yml` files and two blocks in `docs/ai-connector-guide.md` omitted the `config:` level entirely. README also documented `syncCursorInDBEvery`'s default as `2`; it is `10`.

## [0.5.4] - 2026-09-03

### Changed

- **`AbstractQueue.terminate()` now takes `success` — a breaking change for custom queue adapters.**
  The signature went from `terminate(self, iteration: int)` to
  `terminate(self, iteration: int, success: bool = True)`, and the producer now always passes the
  keyword. The default makes the *call* compatible, but an adapter that still declares the old
  two-argument signature raises `TypeError: terminate() got an unexpected keyword argument 'success'`
  on every run, at the very end of the stream. The three bundled adapters are updated; anyone who
  has written their own against the documented `Queue` interface must add the parameter and send
  `QUEUE_TERMINATION_ERROR` instead of `QUEUE_TERMINATION` when it is `False`.

- **The `rabbitmq` and `kafka` *queue* adapters are now documented as unmaintained, because they do
  not run.** Both were listed as production-ready in `README.md` and `CLAUDE.md`. In fact their
  consumers call `write_records_and_update_cursor(source_records=...)` while that method takes
  `df_source_records`, so they raise `TypeError` on the first message — broken since the connectors
  move in `e183fa5`, long before this release. They also keep private copies of the termination
  handling that still test `== QUEUE_TERMINATION` only, so they would not stop cleanly on the new
  error signal either. Only `python_queue` routes through
  `AbstractQueueConsumer.process_queue_message`. No code changed: this is a correction to the docs,
  which promised support that has not existed for some time. Use `python_queue`. This concerns the
  queue adapters only — the Kafka **source** is maintained and has its own e2e workflow.

### Fixed

- **A failed run published its partial data and was recorded as successful.** The producer terminated the queue the same way whether it had finished the stream or died on a source error. The consumer reads that signal as "last iteration": it flushed, set the job to `SUCCEEDED`, and called `finalize()` — which on the BigQuery destination copies the staging table over the destination table with `WRITE_TRUNCATE`. A source error halfway through a full refresh therefore *replaced a complete table with a partial one*, and `stream_jobs` said the run succeeded; only the process exit code disagreed. Incremental streams appended their partial batch and moved the watermark past records they had never fetched.

  `queue.terminate()` now takes `success`, and sends `QUEUE_TERMINATION_ERROR` instead of `QUEUE_TERMINATION` when the producer stopped on an error. On that signal the consumer still drains and flushes, then does **not** call `finalize()`, does **not** mark the job `SUCCEEDED`, and returns `SOURCE_ERROR`. The destination table is left exactly as it was.

  What the flush buys differs by sync mode. An **incremental** job stays `RUNNING`, so the next run resumes it, the producer picks up from the destination cursors the failed run wrote, and the rows already staged in `{table}_incremental` are published by the next successful `finalize()` — nothing is re-fetched and nothing is duplicated. A **full refresh** does not resume: `get_or_create_job()` cancels a `RUNNING` full-refresh job and starts a new one (see 0.5.2), and the new `job_id` has no destination cursor, so `_ensure_clean_temp_table()` drops `_temp` and the run starts over. The flush is wasted work there; it is kept because the code path is shared and the cost is one load job, not because a full refresh resumes.

  Nothing changes on a successful run: `publish` defaults to `True` on both destination entry points, and the existing termination signal is unchanged.

- **"Source failed to fetch data from the first iteration" was logged for streams that were simply empty.** The destination could not tell a producer that died before yielding anything from a stream that genuinely has no rows, so it asserted failure for both. It now uses the producer's outcome, and only says "failed" when the producer actually failed.

- **0.5.3's partition-column check only ran on one of the three BigQuery destinations, and `bigquery_streaming` had none at all.** `BigQueryConfigDetails` got a `model_validator`; `BigQueryStreamingConfigDetails` and `BigQueryStreamingV2ConfigDetails` got nothing, so `unnest: true` pipelines on the streaming destinations were not covered by the guardrail the release note described. What they did instead: `bigquery_streaming_v2` failed mid-run in `_partition_clause()` — but only on a full refresh, because in `stream` sync mode `finalize()` returns immediately and never reaches it; `bigquery_streaming` never failed anywhere. All three destinations now run the same check, and it covers the column's **type** as well as its presence, so a `STRING` partition column or `HOUR` on a `DATE` column is caught rather than left to BigQuery.

  The check is deliberately **not** equally fatal everywhere: it raises only where the spec actually reaches a table, and warns otherwise. On the batch destination every load job stamps `time_partitioning` onto the temp table it creates, so a bad field fails every run and is rejected at config validation, as in 0.5.3. On the two streaming destinations the only thing that ever applies partitioning is `create_table`, and once the table exists BigQuery answers `Conflict` and keeps the table's own spec — meaning a wrong field has had no effect for as long as the table has existed, and the pipeline has been running correctly the whole time. Raising there would have stopped working pipelines on upgrade over a setting that does nothing, so those cases warn (naming the field and the columns) and the run proceeds untouched. Creating a table that does not yet exist does raise, in place of BigQuery's opaque error.

- **`unnest: true` with no `time_partitioning` at all resolved to a column that cannot exist.** `field` defaults to `_bizon_loaded_at`, but with `unnest: true` the table holds exactly the columns in `record_schemas`, so the default named a column bizon does not write. A config that never mentioned partitioning was therefore rejected outright by 0.5.3 on the batch destination, and failed at table creation on the streaming ones. An unwritten `field` now falls back to ingestion-time partitioning (`_PARTITIONDATE`) and logs the substitution; a `field` the user actually wrote is still checked. Nobody has to touch a config to upgrade.

- **`bigquery_streaming` silently discarded a partitioning spec that had drifted from its live table.** It appends straight into the table and has no `finalize()`, so `create_table` is the only place partitioning is applied — and its `Conflict` handler reconciled the schema while ignoring partitioning entirely. A config asking for one partition column against a table partitioned on another (or on nothing) produced no signal in the logs, run after run. The `Conflict` path now compares both specs and warns, naming each. BigQuery still cannot repartition in place; rebuilding the table remains the only fix.

- **Every streaming config in a process shared one `TimePartitioning` object.** Both streaming configs declared `time_partitioning` with `default=TimePartitioning(...)`, and pydantic v2 does not copy a `BaseModel` passed as `default`. Latent until something mutated it — which the new validator does. Both now use `default_factory`. The resolved default is unchanged.

## [0.5.3] - 2026-08-20

### Fixed

- **Destination tables created before 0.4.0 are still unpartitioned, and every run since has silently kept them that way.** Publishing has used a copy job since 0.4.0 (`_copy_temp_to_main()`), and a copy job into a table that *already exists* keeps that table's own partitioning spec — verified against the API: `WRITE_TRUNCATE` from a `DAY`-partitioned staging table onto an unpartitioned table succeeds, reports success, and leaves the table unpartitioned. So a table first created by the pre-0.4.0 `CREATE TABLE AS SELECT` scans in full forever, no matter what `time_partitioning` says, with nothing in the logs to indicate it. `finalize()` now compares the staging table's actual spec against the destination table's before publishing and logs a warning naming both when they differ. Fixing it requires a rebuild, because BigQuery cannot change an existing table's partitioning at all — see `enforce_partitioning` below. Tables bizon creates itself are unaffected: a copy job into a table that does not exist does inherit the staging table's partitioning and clustering.

- **The partition column was hardcoded to `_bizon_loaded_at` on the batch destination, so `unnest: true` pipelines could not load at all.** `BigQueryConfigDetails.time_partitioning` was a bare `DAY|HOUR|MONTH|YEAR` enum and `_build_load_job_config()` always passed `field="_bizon_loaded_at"` — but with `unnest: true` the table holds only the columns declared in `record_schemas`, where that column does not exist, so the load job failed mid-run on a column BigQuery could not find. `time_partitioning` now takes the `{type, field}` shape the streaming destinations already had, `field` is plumbed through to the load job, and `field: null` selects ingestion-time partitioning. Existing configs are unchanged: a bare `time_partitioning: DAY` still validates and still resolves to `_bizon_loaded_at`/`DAY`. The three BigQuery destinations now share one `TimePartitioning` model instead of three byte-identical copies that had drifted apart. Note for anyone already running `unnest: true` on the batch destination: that pipeline was failing inside the load job before, and now fails at config validation with a message naming the column and the available ones — a better error, not a new break.

- **`bigquery_streaming_v2` published every full-refresh table unpartitioned and unclustered, and its first incremental run always 404'd.** The staging table was carefully created with `time_partitioning` and `clustering_fields`, then `finalize()` threw both away by publishing with `CREATE OR REPLACE TABLE main AS SELECT * FROM temp` — CTAS does not inherit either, so the configurable `time_partitioning.field` never reached a published table. BigQuery then pins that spec: it rejects any later attempt to replace the table with a different one. The publish DDL now spells out `PARTITION BY` / `CLUSTER BY`, so new tables are born with the configured layout. The incremental path now creates the main table (partitioned and clustered) before the `INSERT INTO`, which previously failed with a 404 whenever the table did not yet exist. `bigquery_streaming` (v1) is unaffected — it has no `finalize()` and no staging table, and already sets partitioning and clustering when it creates the table it appends to.

### Added

- **`enforce_partitioning` (default `false`) on the `bigquery` and `bigquery_streaming_v2` destinations** — opt in to having a **full refresh** drop and recreate a destination table whose partitioning does not match the config. Dropping is the only repartitioning mechanism BigQuery offers (`Cannot replace a table with a different partitioning spec. Instead, DROP the table, and then recreate it.`), and it is off by default because the table is briefly absent and its description, labels, table ACLs and policy tags are not recreated. It is restricted to full refreshes, where the staging table already holds every row that will exist, so the rebuild is lossless and free. An incremental run stages only its own delta and therefore never rebuilds, even with the flag on: it warns and points at `bizon stream reset <config>`, which re-fetches the stream, publishes as a full refresh, and leaves the job incremental so the next run resumes normally.

  On `bigquery_streaming_v2` the flag also decides what the publish DDL declares. BigQuery rejects `CREATE OR REPLACE TABLE` whenever the declared spec differs from the existing table's — in *either* direction — so the DDL has to describe whatever spec the table will actually end up with. With the flag off and a mismatch, it declares the table's **current** spec and warns, so existing pipelines keep running exactly as before; this also covers changing `time_partitioning.field` on a live pipeline, which would otherwise fail on the next run now that the field is configurable.

### Changed

- The `time_partitioning` config block now rejects unknown keys (`extra="forbid"`, matching the rest of the destination config). A mistyped `filed:` used to be accepted and silently ignored, which is the same class of silent misconfiguration as the bugs above.

## [0.5.2] - 2026-08-07

### Fixed

- **A `full_refresh` run resumed a job left `running` by a killed process, so the destination table was never republished.** An external kill (Kubernetes `activeDeadlineSeconds`, OOM, preemption) never gets to mark its job `failed`, so it always leaves a `running` row behind. Resuming is right for `incremental`, but a full refresh has nothing worth resuming: the run continued a stale item list, never reached the last iteration, and so never called `finalize()` — and because the job stayed `running`, the next run resumed it too. The table was served indefinitely at its last successfully published contents while every run reported success. Observed in production as a table stuck at week-old data through seven consecutive "successful" runs. `get_or_create_job()` now cancels a `running` job and starts a fresh one when the sync mode is `full_refresh`. Stream resets are unaffected: they are incremental jobs and keep their own `stream_resets` recovery contract.

- **A `full_refresh` run did not clear its staging table, so a crashed attempt's rows were published alongside the next attempt's.** Loads always `WRITE_APPEND` into `{table}_temp` and `finalize()` publishes it with a `WRITE_TRUNCATE` copy, but `_ensure_clean_temp_table()` only dropped a stale temp table for *reset* runs — even though a plain full refresh stages into the same table and publishes the same way. Seen alongside the issue above: 132k rows accumulated in `_temp` across seven killed attempts, with overlapping and missing cursor ranges. The guard now covers every run that publishes with `WRITE_TRUNCATE`. A plain incremental stages into `{table}_incremental` and still appends across runs, unchanged.

- **Concurrent pipelines sharing a schema crashed creating the state tables.** `create_all_tables()` inspects before creating, but inspect-then-create is not atomic: pipelines sharing a source (and so a dataset/schema) and starting on the same cron all saw a table missing, all issued `CREATE TABLE`, and every process but one died with `409 Already Exists` on BigQuery (`DuplicateTable` on Postgres). Losing that race is not an error, so it is now tolerated when the tables do exist afterwards, and still raised otherwise. This race was always present for every state table; it only became reachable when a table was missing, which is why it surfaced on the first run after 0.5.0 added `stream_resets`.

- **Resuming a job whose last cursor had no pagination failed with an unattributable error.** `create_destination_cursor()` stores a falsy pagination as SQL `NULL` rather than `"{}"`, while the reader called `json.loads()` on it unconditionally, producing `the JSON object must be str, bytes or bytearray, not NoneType` — naming neither the job, the stream, nor a remedy, and sending at least one investigation down an API/auth dead end. Such a job genuinely cannot be resumed (an empty pagination means the source was already exhausted, and handing it back to the source would restart it from the first page and re-fetch the whole stream), so it now fails with a message naming the job id, the stream, and how to recover.

## [0.5.1] - 2026-08-06

### Fixed

- **`pip install bizon` with no extras produced a CLI that could not start.** Every command, `bizon --help` included, failed with `ImportError: cannot import name 'bigquery' from 'google.cloud'`. `bizon.common.models` imports every destination config unconditionally (pydantic needs the classes to build the discriminated union), and the BigQuery config pulled in `table_naming` purely for a string constant — but that module imported `google.cloud.bigquery` at module level, so the whole CLI depended on the `bigquery` extra. This affected anyone using only the `file` or `logger` destination. The import is now made inside `resolve_default_table_id()`, which is the only thing that needs it and only runs when a BigQuery destination is actually writing. Present since well before 0.5.0.

## [0.5.0] - 2026-08-06

### Added

- **Stream reset for incremental syncs** — one run that re-fetches an incremental stream in full and *replaces* the destination table, after which incremental resumes from that run. Previously the only way to rebuild a drifted table was to delete backend rows by hand: the watermark (`last_run`, taken from the last succeeded job) had no escape hatch.

  Three ways to ask for one, all equivalent:

  ```bash
  bizon run config.yml --reset                    # one-shot, manual
  bizon stream reset config.yml                   # queued, consumed by the next run
  bizon stream reset config.yml --cancel          # withdraw it
  bizon stream reset config.yml --stream deals    # pick the stream, for templated configs
  ```

  ...or `source.reset: true` in the config. `bizon stream reset` records the request in the backend rather than running anything, so a pipeline whose command line is fixed by a scheduler picks it up with no change to its cron/Airflow job.

- Requests are **scoped to a single stream**, keyed on `(name, source_name, stream_name)` — the same triple as the watermark they override — so resetting one stream never affects another under the same pipeline name.

- During a reset the producer skips the watermark and calls `get()` instead of `get_records_after()`, and the run reaches destinations as `sync_mode: full_refresh` so they replace their table through their existing full-refresh path (for `bigquery`: staging into `{table}_temp`, then a `WRITE_TRUNCATE` copy job). The job row stays `incremental`, so the reset run becomes the next run's watermark. The request stays bound to the job running it, so a crashed reset is retried as a reset rather than silently degrading into an append.

- Only meaningful for `sync_mode: incremental` (ignored with a warning otherwise), and supported by every destination with a working full-refresh path. The exception is `bigquery_streaming`, which has no staging table and appends even on a full refresh, so a reset there is rejected at config validation instead of duplicating data.

### Changed

- `AbstractBackend` gains five `stream_resets` methods. Backends bundled with bizon implement them; an out-of-tree `AbstractBackend` subclass will need them added. Adds a `stream_resets` table, created automatically alongside the existing ones — no migration needed.

## [0.4.1] - 2026-06-29

### Fixed
- BigQuery batch destination (`bigquery`): metadata columns (`_source_record_id`, `_source_timestamp`, `_bizon_extracted_at`, `_bizon_loaded_at`, `_bizon_id`) were declared `REQUIRED` in the load-job schema, but BigQuery forbids promoting an existing `NULLABLE` column to `REQUIRED`. Load jobs against any table whose metadata columns were already `NULLABLE` failed with `400 Provided Schema does not match Table ... Field _source_record_id has changed mode from NULLABLE to REQUIRED`, breaking every affected pipeline (most visibly in `stream` mode, which loads directly into the final table). These columns are now `NULLABLE` (bizon always populates them, so only the BQ-level NOT NULL constraint is dropped, not data). Load jobs additionally set `ALLOW_FIELD_RELAXATION` and `ALLOW_FIELD_ADDITION` so any table created `REQUIRED` by the previous behavior self-heals on its next load without a manual migration.

## [0.4.0] - 2026-06-26

### Added
- **Secret manager references** for config: any string field can now reference a managed secret with a URI scheme instead of plaintext or an env var. Google Secret Manager is the first provider: `token: gsm://notion-api-token` resolves to the secret's latest version, `gsm://my-secret/versions/3` pins a version, and a full `gsm://projects/<p>/secrets/<id>/versions/<n>` resource path is used as-is. References also work **inline** inside a larger string, e.g. `dsn: "postgres://u:${gsm://db-pw}@host/db"`, and multiple `${...}` tokens per value are allowed. A built-in `env://VAR` scheme exposes environment variables the same way (and, unlike the legacy whole-value `BIZON_ENV_` prefix, works inline too) — `BIZON_ENV_` keeps working unchanged. Resolution happens once over the raw config before validation, so **no connector changes are needed** — sources/destinations keep reading plain strings. GSM uses Application Default Credentials (workload identity / ambient creds); set provider defaults under an optional top-level `secrets:` block (e.g. `secrets.gsm.project_id`). New optional dependency: `pip install 'bizon[secretmanager]'`. Validate references before a run with `bizon secrets check <config>`, which dry-runs every reference and reports resolved/failed with masked output.
- **GBIF occurrence source connector**: a no-auth, high-volume public API (occurrence search exposes ~3.9B rich ~2KB records via offset/limit pagination, capped at offset 100,000). Auto-discovered like other sources; `full_refresh` only. Useful as a load generator for benchmarking destination throughput where small sources like pokeapi can't fill a size-based buffer. Ships with a to-logger example config.
- BigQuery batch destination: `create_dataset` config flag (default `false`). When enabled, the dataset is created if it does not exist before the first write; when disabled, a missing dataset raises a clear error up front instead of failing load jobs with retried 404s mid-run. (The destination's `check_connection` was never invoked during a run, so datasets were not auto-created previously.)
- BigQuery batch destination: optional asynchronous, batched load jobs to raise throughput and cut the per-table load-job quota. Enable with `async_load: true`; tune with `load_files_per_job` (GCS files batched into one load job, default 10) and `load_max_in_flight_jobs` (back-pressure bound, default 3). Buffer flushes upload to GCS and submit load jobs without blocking, batching multiple files into fewer jobs and overlapping uploads with loads. Destination cursors are created only once a load lands and strictly in submission order, and a failed load aborts the run before any later cursor is written — so successful cursors always stay a contiguous prefix and recovery (`get_last_cursor_by_job_id`) resumes from the last good point and re-fetches the failed range, preserving the at-least-once contract with no lost records. Disabled by default (`async_load: false`) — no behavior change for existing pipelines.

### Changed
- BigQuery batch destination (`bigquery`) `finalize()` now publishes the temp table to the main table with a **copy job** (`copy_table`) instead of query DML. Full refresh uses `WRITE_TRUNCATE` and incremental uses `WRITE_APPEND`. Copy jobs are free (metadata-only) and near-instant, whereas the previous `CREATE OR REPLACE TABLE ... AS SELECT *` / `INSERT INTO ... SELECT *` scanned and rewrote the whole temp table and were billed on bytes processed. The incremental first run now also inherits the temp table's `_bizon_loaded_at` partitioning (previously lost by `CREATE TABLE AS SELECT`).
- BigQuery destinations (`bigquery`, `bigquery_streaming`, `bigquery_streaming_v2`) now prefix auto-generated table names with `_bizon_` so bizon-managed tables are clearly namespaced in shared datasets. This is **backwards compatible**: when no explicit `destination_id` is set, the destination first checks whether the legacy unprefixed table (`{source}_{stream}`) already exists — if it does, it keeps writing to it untouched, so existing pipelines are never disrupted; only brand-new tables get the `_bizon_` prefix. The lookup result is cached (one `get_table` call per run) and any non-`NotFound` error falls back to the legacy name. An explicit `destination_id` is never prefixed. Temp/staging tables (`_temp` / `_incremental`) inherit the resolved name. The prefix is configurable per destination via the new `table_prefix` field (default `_bizon_`; set to `""` to disable).

### Fixed
- BigQuery streaming destinations (`bigquery_streaming`, `bigquery_streaming_v2`) now pass `exists_ok=True` when creating the dataset in `check_connection`, avoiding a 409 `Conflict` when multiple workers race to create the same missing dataset.

## [0.3.16] - 2026-04-20

### Fixed
- Cursor resume crashed with `ValueError: malformed node or string on line 1: <ast.Name object>` whenever the stored pagination dict contained a boolean or `None`. Pagination is written to the backend via `json.dumps`, but the producer was reading it back with `ast.literal_eval`, which can't parse JSON's `true` / `false` / `null` (they become `ast.Name` nodes). Connectors like Notion (`has_more`, `data_sources_loaded`) and Cycle (GraphQL `pageInfo.hasNextPage`) could never resume — the first retry would hit this error and the pod would exit with `BACKEND_ERROR`. Switched the producer to `json.loads`, matching the write path.

## [0.3.15] - 2026-04-17

### Fixed
- Kafka rebalance storm, take 2: 0.3.14's "log-and-continue on ILLEGAL_GENERATION" was incorrect — librdkafka did not auto-rejoin after a commit-time generation failure, so the consumer stayed permanently in a stale generation and every subsequent commit failed indefinitely. Reverted to the 0.3.13 recreate-in-place behavior AND added **static membership** (KIP-345): `group.instance.id` is now derived from the `HOSTNAME` env var (auto-populated by Kubernetes to the pod name). With a stable instance ID, the close+recreate on `ILLEGAL_GENERATION` reconnects as the same member instead of joining as a new one, so the broker skips the full-group rebalance. This breaks the cascade that made one pod's eviction invalidate all 15 others. Users can override by setting `group.instance.id` explicitly in `consumer_config`.

## [0.3.14] - 2026-04-17

### Fixed
- Kafka consumer rebalance storm: on `ILLEGAL_GENERATION` / `UNKNOWN_MEMBER_ID` during commit, the source no longer closes and recreates the Consumer. Closing sends `LeaveGroup`, which triggers a group-wide rebalance that invalidates every other consumer's generation, causing them to recreate too — a self-sustaining cascade observed in production with 16 replicas evicting in perfect millisecond-synchrony every ~35s. librdkafka's group state machine already handles the rejoin automatically on the next `consume()` call, preserving `member.id` and keeping the rest of the group undisturbed. Commit errors are now log-and-continue for this error class.

## [0.3.13] - 2026-04-17

### Changed
- Kafka source no longer crashes the streaming pipeline when commit fails with `ILLEGAL_GENERATION` / `UNKNOWN_MEMBER_ID` (consumer evicted from the group). Previously the source closed the consumer and re-raised, causing the runner to exit with `SOURCE_ERROR` and the pod to be restarted by Kubernetes. The source now closes the evicted consumer, recreates a fresh one in place, and returns — the next iteration's `subscribe()` / `assign()` rejoins the group cleanly. Uncommitted records from the failed batch may be reprocessed by the new partition owner, which is consistent with Bizon's at-least-once delivery contract.

## [0.3.12] - 2026-04-17

### Fixed
- Streaming runner crashed with a secondary `AttributeError: ERROR` when `source.commit()` raised, because `PipelineReturnStatus.ERROR` does not exist on the enum. The error branch now uses `PipelineReturnStatus.SOURCE_ERROR`, matching the convention used in `producer.py`, so the runner reports a clean Failure status instead of hiding the real commit error behind an enum lookup.

## [0.3.11] - 2026-04-17

### Fixed
- Kafka source now closes the consumer and exits when commit fails with `ILLEGAL_GENERATION` or `UNKNOWN_MEMBER_ID` (consumer evicted from the group). Previously these errors were silently swallowed, causing the evicted consumer to keep processing and duplicating writes with the new partition owner until the next rebalance. The pod now exits cleanly and Kubernetes restarts it with a fresh consumer that rejoins the group.

## [0.3.9] - 2026-04-07

### Fixed
- Reverted the streaming runner ThreadPoolExecutor changes from 0.3.8: the intended `consume(N+1)`/`write(N)` overlap was not actually achieved (the loop waited for the previous write before consuming the next batch), adding thread overhead and a one-iteration commit delay without throughput gain. Restored the simple sequential loop. The `max.poll.interval.ms=600000` Kafka consumer default introduced in 0.3.8 is retained as a safety net.

## [0.3.8] - 2026-04-03

### Fixed
- Kafka consumer stalling due to rebalance by overlapping consume and BigQuery writes in separate threads
- Added `max.poll.interval.ms` default (10 min) to Kafka consumer config

## [0.3.7] - 2026-04-03

### Fixed
- Kafka source crashing with `UnicodeDecodeError` on messages containing non-UTF-8 bytes

## [0.3.6] - 2026-04-03

### Fixed
- BigQuery streaming v2 silently dropping large rows when all rows in a batch exceed `MAX_ROW_SIZE_BYTES`

## [0.3.5] - 2026-04-03

### Fixed
- Kafka source crashing on messages with unescaped control characters in JSON strings
- BigQuery streaming v2 crashing with `max_workers must be greater than 0` when batch list is empty

## [0.3.4] - 2026-04-02

### Fixed
- BigQuery streaming v2 crashing on unnested rows with dict/list values (e.g. `__schema` from Debezium CDC)

## [0.3.2] - 2026-03-04

### Fixed
- BigQuery incremental sync failing on first run when main table doesn't exist yet

## [0.3.1] - 2026-02-06

### Added
- Auto-load `.env` file when running `bizon run`
- `--env-file` CLI option to specify a custom env file path

## [0.3.0] - 2026-01-06

### Added
- Incremental sync support for Notion source
- BigQuery streaming destinations improvements
- Automated GitHub releases on tag push
- CHANGELOG.md for tracking changes

### Changed
- Removed `safe_cast_record_values` from BigQuery streaming destinations

## [0.2.0]

### Fixed
- Resolved merge conflicts with gorgias branch

## [0.1.0] - Initial Release

### Added
- Core EL framework with producer-consumer pattern
- Source abstraction with auto-discovery
- Destination abstraction with buffering
- Queue implementations: python_queue, kafka, rabbitmq
- Backend implementations: sqlite, postgres, bigquery
- Runner implementations: thread, process, stream
- CLI commands: `bizon run`, `bizon source list`, `bizon stream list`
- Built-in source connectors
- Built-in destination connectors
- Transform system for data transformations
- Cursor-based checkpointing for fault tolerance

[Unreleased]: https://github.com/bizon-data/bizon-core/compare/v0.4.0...HEAD
[0.4.0]: https://github.com/bizon-data/bizon-core/compare/v0.3.16...v0.4.0
[0.3.1]: https://github.com/bizon-data/bizon-core/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/bizon-data/bizon-core/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/bizon-data/bizon-core/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/bizon-data/bizon-core/releases/tag/v0.1.0
