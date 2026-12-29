import io
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import polars as pl
import pytest
from google.api_core.exceptions import NotFound

from bizon.destination.destination import DestinationWriteError
from bizon.destination.models import destination_record_schema
from bizon.engine.backend.models import JobStatus


class FakeBigQuery:
    """Tables as lists of record ids, fed by load jobs from an in-memory bucket."""

    def __init__(self):
        self.tables = {}
        self.blobs = {}
        self.copies = []
        self.unloadable = None

    def get_dataset(self, dataset_ref):
        return MagicMock()

    def get_table(self, table_id):
        if table_id not in self.tables:
            raise NotFound(table_id)
        return MagicMock(time_partitioning=None, clustering_fields=None)

    def delete_table(self, table_id, not_found_ok=False):
        self.tables.pop(table_id, None)

    def load_table_from_uri(self, uris, table_id, job_config):
        uris = [uris] if isinstance(uris, str) else uris

        def result(timeout=None):
            files = [pl.read_parquet(io.BytesIO(self.blobs[uri.split("/", 3)[3]])) for uri in uris]
            rows = [record for file in files for record in file["_source_record_id"]]
            if self.unloadable in rows:
                raise RuntimeError("load job failed")
            self.tables.setdefault(table_id, []).extend(rows)
            return SimpleNamespace(state="DONE")

        return SimpleNamespace(result=result, done=lambda: False)

    def copy_table(self, source, destination, job_config):
        def result(timeout=None):
            self.get_table(source)
            self.copies.append(job_config.write_disposition)
            kept = [] if job_config.write_disposition == "WRITE_TRUNCATE" else self.tables.get(destination, [])
            self.tables[destination] = kept + self.tables[source]

        return SimpleNamespace(result=result)

    def bucket(self):
        def blob(name):
            return SimpleNamespace(
                upload_from_file=lambda stream, content_type: self.blobs.__setitem__(name, stream.read()),
                delete=lambda: self.blobs.pop(name),
            )

        return SimpleNamespace(blob=blob)


def records(*ids) -> pl.DataFrame:
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return pl.DataFrame(
        {
            "bizon_id": list(ids),
            "bizon_extracted_at": [now] * len(ids),
            "bizon_loaded_at": [now] * len(ids),
            "source_record_id": list(ids),
            "source_timestamp": [now] * len(ids),
            "source_data": ["x" * 600_000] * len(ids),
        },
        schema=destination_record_schema,
    )


def write(destination, *pages):
    for iteration, page in enumerate(pages):
        destination.write_or_buffer_records(
            df_destination_records=records(*page), iteration=iteration, pagination={"page": iteration + 1}
        )


def end_run(destination, publish=True):
    destination.write_or_buffer_records(
        df_destination_records=records(), iteration=99, last_iteration=True, publish=publish
    )


@pytest.fixture
def start_run(build_bq_destination, my_sqlite_backend):
    my_sqlite_backend.create_all_tables()
    fake = FakeBigQuery()
    builders = []

    def _start(sync_mode, job_id=None, **config):
        builder = build_bq_destination("bigquery", sync_mode=sync_mode, **config)
        builders.append(builder)
        destination = builder.__enter__()
        job_id = job_id or my_sqlite_backend.create_stream_job("job", "cookie", "test", sync_mode, None).id
        my_sqlite_backend.update_stream_job_status(job_id=job_id, job_status=JobStatus.RUNNING)
        destination.sync_metadata.job_id = job_id
        destination.backend = my_sqlite_backend
        destination.bq_client = fake
        destination.buffer_bucket = fake.bucket()
        return destination

    _start.fake = fake
    _start.status = lambda destination: my_sqlite_backend.get_stream_job_by_id(destination.sync_metadata.job_id).status
    yield _start
    for builder in builders:
        builder.__exit__(None, None, None)


EMPTY_BUFFER_AT_THE_END = [
    pytest.param(0, [["a"], ["b"]], id="unbuffered"),
    pytest.param(0, [["a"], ["b"], []], id="unbuffered-then-empty-page"),
    pytest.param(1, [["a"], ["b", "c"]], id="last-page-oversized"),
    pytest.param(1, [["a"], ["b", "c"], []], id="oversized-then-empty-page"),
]


@pytest.mark.parametrize("async_load", [False, True])
@pytest.mark.parametrize("buffer_size, pages", [*EMPTY_BUFFER_AT_THE_END, pytest.param(1, [["a"]], id="buffered")])
@pytest.mark.parametrize(
    "sync_mode, kept, disposition", [("full_refresh", [], "WRITE_TRUNCATE"), ("incremental", ["old"], "WRITE_APPEND")]
)
def test_staged_rows_are_published_once(
    start_run, bq_ids, sync_mode, kept, disposition, buffer_size, pages, async_load
):
    start_run.fake.tables[bq_ids["table"]] = ["old"]
    destination = start_run(sync_mode, buffer_size=buffer_size, async_load=async_load)

    write(destination, *pages)
    end_run(destination)

    assert start_run.fake.tables == {bq_ids["table"]: kept + [record for page in pages for record in page]}
    assert start_run.fake.copies == [disposition]
    assert start_run.status(destination) == JobStatus.SUCCEEDED


@pytest.mark.parametrize("sync_mode, staging", [("full_refresh", "temp"), ("incremental", "incremental")])
def test_run_without_records_does_not_publish_leftover_staged_rows(start_run, bq_ids, sync_mode, staging):
    tables = {bq_ids["table"]: ["old"], bq_ids[staging]: ["leftover"]}
    start_run.fake.tables = dict(tables)
    destination = start_run(sync_mode, buffer_size=0)

    end_run(destination)

    assert start_run.fake.tables == tables
    assert start_run.status(destination) == JobStatus.RUNNING


@pytest.mark.parametrize("buffer_size, pages", EMPTY_BUFFER_AT_THE_END)
def test_failed_producer_does_not_publish(start_run, bq_ids, buffer_size, pages):
    start_run.fake.tables[bq_ids["table"]] = ["old"]
    destination = start_run("full_refresh", buffer_size=buffer_size)

    write(destination, *pages)
    end_run(destination, publish=False)

    assert start_run.fake.tables[bq_ids["table"]] == ["old"]
    assert start_run.status(destination) == JobStatus.RUNNING


@pytest.mark.parametrize("buffer_size, pages", [(0, [["a"]]), (1, [["a"]])])
def test_failed_final_async_load_leaves_the_job_resumable(start_run, bq_ids, buffer_size, pages):
    destination = start_run("incremental", buffer_size=buffer_size, async_load=True)
    start_run.fake.unloadable = "a"

    write(destination, *pages)
    with pytest.raises(RuntimeError, match="load job failed"):
        end_run(destination)

    assert bq_ids["table"] not in start_run.fake.tables
    assert start_run.status(destination) == JobStatus.RUNNING


def test_oversized_page_does_not_get_a_cursor_before_the_async_loads_preceding_it(start_run):
    destination = start_run("incremental", buffer_size=1, async_load=True)
    start_run.fake.unloadable = "a"

    with pytest.raises((RuntimeError, DestinationWriteError)):
        write(destination, ["a"], ["b", "c"])
        end_run(destination)

    assert destination.backend.get_last_cursor_by_job_id(destination.sync_metadata.job_id) is None


@pytest.mark.parametrize("variant", ["bigquery", "streaming", "streaming_v2"])
@pytest.mark.parametrize("sync_mode", ["full_refresh", "incremental"])
def test_every_variant_finalizes_before_reporting_success(build_bq_destination, variant, sync_mode):
    with build_bq_destination(variant, sync_mode=sync_mode, buffer_size=0) as destination:
        calls = MagicMock()
        destination.write_records = MagicMock(return_value=(True, ""))
        destination.finalize = calls.finalize
        destination.backend.update_stream_job_status = calls.update_status

        write(destination, ["a"])
        end_run(destination)

    assert [call[0] for call in calls.mock_calls] == ["finalize", "update_status"]
    assert calls.update_status.call_args.kwargs["job_status"] == JobStatus.SUCCEEDED
