import json
from collections import Counter

import pytest

from bizon.connectors.destinations.file.src.destination import FileDestination
from bizon.engine.backend.models import JobStatus, StreamJob
from bizon.engine.engine import RunnerFactory
from bizon.engine.runner.runner import AbstractRunner

SOURCE = """
from typing import List, Optional

from bizon.source.config import SourceConfig
from bizon.source.models import SourceIteration, SourceRecord
from bizon.source.source import AbstractSource


class PagesConfig(SourceConfig):
    pages: List[List[str]]
    new_pages: List[List[str]] = [[]]
    failing_page: Optional[int] = None
    state: Optional[str] = None


class PagesSource(AbstractSource):
    @staticmethod
    def streams():
        return ["pages"]

    @staticmethod
    def get_config_class():
        return PagesConfig

    def get_authenticator(self):
        return None

    def check_connection(self):
        return True, None

    def get_total_records_count(self):
        return None

    def _page(self, pages, pagination):
        page = (pagination or {}).get("page", 0)
        if page == self.config.failing_page:
            raise RuntimeError("source is down")
        return SourceIteration(
            records=[SourceRecord(id=i, data={"id": i, "padding": "x" * 600_000}) for i in pages[page]],
            next_pagination={"page": page + 1} if page + 1 < len(pages) else {},
            next_state={"token": self.config.state} if self.config.state else None,
        )

    def get(self, pagination=None):
        return self._page(self.config.pages, pagination)

    def get_records_after(self, source_state, pagination=None):
        return self._page(self.config.new_pages, pagination)
"""

# Records are ~0.6 MB: with a 1 MB buffer, one fits and a page of two is oversized.
EMPTY_BUFFER_AT_THE_END = [
    pytest.param(0, [["a"], ["b"]], id="unbuffered"),
    pytest.param(0, [["a"], ["b"], []], id="unbuffered-then-empty-page"),
    pytest.param(1, [["a", "b"]], id="only-page-oversized"),
    pytest.param(1, [["a"], ["b", "c"]], id="last-page-oversized"),
    pytest.param(1, [["a"], ["b", "c"], []], id="oversized-then-empty-page"),
]
BUFFERED_AT_THE_END = pytest.param(1, [["a", "b"], ["c"]], id="buffered")


@pytest.fixture
def finalized(monkeypatch):
    calls = []
    finalize = FileDestination.finalize

    def counting_finalize(self):
        calls.append(self.sync_metadata.job_id)
        return finalize(self)

    monkeypatch.setattr(FileDestination, "finalize", counting_finalize)
    return calls


@pytest.fixture
def pipeline(tmp_path):
    return Pipeline(tmp_path)


class Pipeline:
    def __init__(self, tmp_path):
        self.tmp_path = tmp_path
        self.published_file = tmp_path / "out.json"
        (tmp_path / "source.py").write_text(SOURCE)

    def run(self, sync_mode, buffer_size, **source):
        self.runner = RunnerFactory.create_from_config_dict(
            {
                "name": "publish test",
                "source": {
                    "source_file_path": str(self.tmp_path / "source.py"),
                    "name": "pages",
                    "stream": "pages",
                    "sync_mode": sync_mode,
                    "cursor_field": "id",
                    **source,
                },
                "destination": {
                    "name": "file",
                    "config": {"destination_id": str(self.tmp_path / "out"), "buffer_size": buffer_size},
                },
                "engine": {
                    "backend": {
                        "type": "sqlite",
                        "config": {"database": str(self.tmp_path / "state"), "schema": "main"},
                    },
                    "runner": {"type": "thread", "config": {"consumer_start_delay": 0, "is_alive_check_interval": 0}},
                },
            }
        )
        return self.runner.run()

    def published(self):
        if not self.published_file.exists():
            return []
        return [json.loads(line)["source_record_id"] for line in self.published_file.read_text().splitlines()]

    def staged_files(self):
        return [p.name for p in self.tmp_path.glob("out_*.json")]

    def jobs(self):
        with AbstractRunner.get_backend(self.runner.bizon_config).session() as session:
            return session.query(StreamJob).order_by(StreamJob.created_at).all()

    def job_statuses(self):
        return [job.status for job in self.jobs()]


@pytest.mark.parametrize("sync_mode", ["full_refresh", "incremental"])
@pytest.mark.parametrize("buffer_size, pages", [*EMPTY_BUFFER_AT_THE_END, BUFFERED_AT_THE_END])
def test_successful_run_is_published_once(pipeline, finalized, sync_mode, buffer_size, pages):
    status = pipeline.run(sync_mode, buffer_size, pages=pages)

    assert status.is_success
    assert pipeline.published() == [record for page in pages for record in page]
    assert pipeline.staged_files() == []
    assert len(finalized) == 1
    assert pipeline.job_statuses() == [JobStatus.SUCCEEDED]


@pytest.mark.parametrize("buffer_size, pages", EMPTY_BUFFER_AT_THE_END)
def test_next_incremental_run_only_adds_new_records(pipeline, buffer_size, pages):
    pipeline.run("incremental", buffer_size, pages=pages)

    status = pipeline.run("incremental", buffer_size, pages=pages, new_pages=[["new"]])

    assert status.is_success
    assert pipeline.published() == [record for page in pages for record in page] + ["new"]


@pytest.mark.parametrize("buffer_size, pages", EMPTY_BUFFER_AT_THE_END)
def test_next_full_refresh_replaces_the_previous_one(pipeline, buffer_size, pages):
    pipeline.run("full_refresh", buffer_size, pages=pages)

    pipeline.run("full_refresh", buffer_size, pages=[["z"]])

    assert pipeline.published() == ["z"]


@pytest.mark.parametrize("sync_mode", ["full_refresh", "incremental"])
@pytest.mark.parametrize("buffer_size", [0, 1])
@pytest.mark.parametrize("pages", [[[]], [[], []]])
def test_run_without_records_publishes_nothing(pipeline, finalized, sync_mode, buffer_size, pages):
    pipeline.published_file.write_text('{"source_record_id": "kept"}\n')

    status = pipeline.run(sync_mode, buffer_size, pages=pages)

    assert status.is_success
    assert pipeline.published() == ["kept"]
    assert finalized == []
    assert pipeline.job_statuses() == [JobStatus.RUNNING]


@pytest.mark.parametrize("sync_mode", ["full_refresh", "incremental"])
def test_failed_producer_with_an_empty_buffer_publishes_nothing(pipeline, finalized, sync_mode):
    status = pipeline.run(sync_mode, 0, pages=[["a"], ["b"]], failing_page=1)

    assert not status.is_success
    assert pipeline.published() == []
    assert finalized == []
    assert pipeline.job_statuses() == [JobStatus.RUNNING]


@pytest.mark.parametrize("buffer_size", [0, 1])
@pytest.mark.parametrize("last_page", [[], ["b"]])
def test_resumed_run_publishes_the_records_staged_before_the_failure(pipeline, finalized, buffer_size, last_page):
    pipeline.run("incremental", buffer_size, pages=[["a"], last_page], failing_page=1)

    status = pipeline.run("incremental", buffer_size, pages=[["a"], last_page])

    assert status.is_success
    assert pipeline.published() == ["a", *last_page]
    assert len(finalized) == 1
    assert pipeline.job_statuses() == [JobStatus.SUCCEEDED]


@pytest.mark.parametrize("sync_mode", ["full_refresh", "incremental"])
def test_retry_of_a_failed_run_has_no_duplicates(pipeline, sync_mode):
    pipeline.run(sync_mode, 0, pages=[["a"], ["b"]], failing_page=1)

    pipeline.run(sync_mode, 0, pages=[["a"], ["b"]])

    assert Counter(pipeline.published()) == {"a": 1, "b": 1}


@pytest.fixture
def finalize_fails_once(monkeypatch):
    finalize = FileDestination.finalize
    failures = [RuntimeError("copy job failed")]

    def flaky_finalize(self):
        if failures:
            raise failures.pop()
        return finalize(self)

    monkeypatch.setattr(FileDestination, "finalize", flaky_finalize)


@pytest.mark.parametrize("sync_mode, reset", [("full_refresh", False), ("incremental", False), ("incremental", True)])
@pytest.mark.parametrize("buffer_size, pages", [*EMPTY_BUFFER_AT_THE_END, BUFFERED_AT_THE_END])
def test_failed_publication_is_retried_by_the_next_run(
    pipeline, finalize_fails_once, sync_mode, reset, buffer_size, pages
):
    status = pipeline.run(sync_mode, buffer_size, pages=pages, reset=reset)

    assert not status.is_success
    assert pipeline.job_statuses() == [JobStatus.RUNNING]

    status = pipeline.run(sync_mode, buffer_size, pages=pages)

    assert status.is_success
    assert pipeline.published() == [record for page in pages for record in page]
    assert pipeline.job_statuses()[-1] == JobStatus.SUCCEEDED


def test_publishing_a_finished_job_keeps_the_state_it_persisted(pipeline, monkeypatch):
    pipeline.run("incremental", 0, pages=[["a"]], state="first")
    finalize = FileDestination.finalize
    monkeypatch.setattr(FileDestination, "finalize", lambda self: 1 / 0)
    pipeline.run("incremental", 0, pages=[["a"]], new_pages=[["b"]], state="second")
    monkeypatch.setattr(FileDestination, "finalize", finalize)

    pipeline.run("incremental", 0, pages=[["a"]], new_pages=[["b"]], state="third")

    assert pipeline.published() == ["a", "b"]
    assert [json.loads(job.incremental_state) for job in pipeline.jobs()] == [{"token": "first"}, {"token": "second"}]
