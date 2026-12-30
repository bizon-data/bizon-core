import json
import os
import signal
import subprocess
import sys
import threading
import time
from queue import Queue

import pytest
import yaml

from bizon.engine.engine import RunnerFactory
from bizon.engine.runner.runner import AbstractRunner

RUN_DEADLINE_SECONDS = 60

SOURCE = """
from bizon.source.config import SourceConfig
from bizon.source.models import SourceIteration, SourceRecord
from bizon.source.source import AbstractSource


class PagesConfig(SourceConfig):
    pages: int
    unwritable_page: int = -1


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

    def get(self, pagination=None):
        page = (pagination or {}).get("page", 0)
        data = {"page": page, "padding": "x" * 600_000}
        if page == self.config.unwritable_page:
            data["not_in_schema"] = True
        next_pagination = {"page": page + 1} if page + 1 < self.config.pages else {}
        return SourceIteration(records=[SourceRecord(id=str(page), data=data)], next_pagination=next_pagination)
"""


def _config(tmp_path, queue: dict, pages: int, unwritable_page: int = -1) -> dict:
    (tmp_path / "source.py").write_text(SOURCE)
    destination_id = str(tmp_path / "out")
    return {
        "name": "full queue test",
        "source": {
            "source_file_path": str(tmp_path / "source.py"),
            "name": "pages",
            "stream": "pages",
            "sync_mode": "incremental",
            "cursor_field": "page",
            "pages": pages,
            "unwritable_page": unwritable_page,
        },
        "destination": {
            "name": "file",
            "config": {
                "destination_id": destination_id,
                # Pages are ~0.6 MB, so each one flushes the page before it.
                "buffer_size": 1,
                "unnest": True,
                "record_schemas": [
                    {
                        "destination_id": destination_id,
                        "record_schema": [{"name": "page", "type": "string"}, {"name": "padding", "type": "string"}],
                    }
                ],
            },
        },
        # Page 3 flushes unwritable page 2: hold it until the producer has filled the queue again (it polls every <1s).
        "transforms": [{"label": "slow", "python": "import time\nif data['page'] == 3:\n    time.sleep(2)"}],
        "engine": {
            "backend": {"type": "sqlite", "config": {"database": str(tmp_path / "state"), "schema": "main"}},
            "queue": {"type": "python_queue", "config": {"consumer": {"poll_interval": 1}, **queue}},
            "runner": {"type": "thread", "config": {"consumer_start_delay": 0, "is_alive_check_interval": 1}},
        },
    }


def _bizon_run(tmp_path, runner: str, config: dict):
    config_path = tmp_path / "config.yml"
    config_path.write_text(yaml.safe_dump(config))
    log_path = tmp_path / "run.log"
    with open(log_path, "w") as log:
        process = subprocess.Popen(
            [sys.executable, "-m", "bizon.cli.main", "run", str(config_path), "--runner", runner],
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            process.wait(timeout=RUN_DEADLINE_SECONDS)
        except subprocess.TimeoutExpired:
            # The whole group: the process runner's workers outlive their parent.
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            pytest.fail(f"bizon run hung for {RUN_DEADLINE_SECONDS}s:\n{log_path.read_text()[-3000:]}")
    return process.returncode, log_path.read_text()


@pytest.mark.parametrize("runner", ["thread", "process"])
@pytest.mark.parametrize(
    "queue, pages",
    [
        pytest.param({"queue": {"max_size": 1}}, 8, id="max_size-blocked-on-data"),
        pytest.param({"queue": {"max_size": 1}}, 5, id="max_size-blocked-on-termination"),
        pytest.param({"queue": {"max_size": 0}, "max_nb_messages": 1}, 8, id="max_nb_messages"),
    ],
)
def test_failed_write_with_a_full_queue_ends_the_run_and_can_be_resumed(tmp_path, runner, queue, pages):
    exit_code, logs = _bizon_run(tmp_path, runner, _config(tmp_path, queue, pages, unwritable_page=2))

    assert exit_code == 1, logs
    assert "Error writing records to destination: Keys do not match the schema" in logs
    assert "(Producer: killed_by_runner, Consumer: destination_error)" in logs

    exit_code, logs = _bizon_run(tmp_path, runner, _config(tmp_path, queue, pages))

    assert exit_code == 0, logs
    written = [json.loads(line)["page"] for line in (tmp_path / "out.json").read_text().splitlines()]
    assert written == list(range(pages))


def test_thread_runner_stops_a_producer_blocked_on_a_full_queue_when_the_consumer_raises(tmp_path, monkeypatch):
    queue = Queue(maxsize=1)

    def consumer_that_raises(*args, **kwargs):
        deadline = time.monotonic() + 10
        while not queue.full() and time.monotonic() < deadline:
            time.sleep(0.05)
        raise RuntimeError("destination could not be created")

    monkeypatch.setattr(AbstractRunner, "instanciate_and_run_consumer", staticmethod(consumer_that_raises))
    runner = RunnerFactory.create_from_config_dict(_config(tmp_path, {"queue": {"max_size": 1}}, pages=8))
    monkeypatch.setattr(runner, "get_kwargs", lambda: {"queue": queue})

    outcome = {}

    def target():
        try:
            runner.run()
        except BaseException as e:
            outcome["error"] = e

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(15)
    if thread.is_alive():
        queue.maxsize = 0  # unblocks the producer: executor threads are joined at interpreter exit
        pytest.fail("runner hung")

    assert str(outcome["error"]) == "destination could not be created"
