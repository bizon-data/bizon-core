import json
import multiprocessing
import multiprocessing.synchronize
import threading
import traceback
from datetime import datetime
from time import sleep
from typing import Tuple, Union

from loguru import logger
from pytz import UTC

from bizon.common.models import BizonConfig
from bizon.engine.backend.backend import AbstractBackend
from bizon.engine.backend.models import CursorStatus
from bizon.engine.queue.queue import AbstractQueue, QueuePutInterrupted
from bizon.source.config import SourceSyncModes
from bizon.source.cursor import Cursor
from bizon.source.models import SourceIncrementalState
from bizon.source.source import AbstractSource

from .models import PipelineReturnStatus


class Producer:
    def __init__(
        self, bizon_config: BizonConfig, queue: AbstractQueue, source: AbstractSource, backend: AbstractBackend
    ):
        self.bizon_config = bizon_config
        self.queue = queue
        self.source = source
        self.backend = backend
        self._bytes_put = 0
        self._iterations_put = 0

    @property
    def name(self) -> str:
        return f"producer-{self.source.config.name}-{self.source.config.stream}"

    def get_or_create_cursor(self, job_id: str, session=None) -> Cursor:
        """Get or create a cursor for the current stream, return the cursor"""
        # Try to get the cursor from the DB
        cursor_from_db = self.backend.get_last_cursor_by_job_id(job_id=job_id)

        cursor = None

        if cursor_from_db:
            # Retrieve the job
            job = self.backend.get_stream_job_by_id(job_id=job_id)

            logger.info(
                f"Recovered cursor from DB for iteration {cursor_from_db.from_source_iteration} -> {cursor_from_db.to_source_iteration}"
            )

            # create_destination_cursor() stores a falsy pagination as NULL: the source was exhausted and every
            # iteration is staged. An incremental job only has its publication left to do. In stream mode there is
            # nothing to publish, and an empty pagination would restart the source from its first page.
            source_exhausted = not cursor_from_db.pagination
            if source_exhausted and self.bizon_config.source.sync_mode != SourceSyncModes.INCREMENTAL:
                raise ValueError(
                    f"Job {job_id} for stream {self.source.config.name}.{self.source.config.stream} cannot be "
                    f"resumed: its last cursor (iteration {cursor_from_db.to_source_iteration}) has no pagination "
                    "left, meaning the source was already exhausted when the run was interrupted. Start a fresh "
                    "run with `force_ignore_checkpoint: true`, or reset the stream with `bizon stream reset`."
                )

            # Initialize the recovery from the DestinationCursor
            cursor = Cursor.from_db(
                source_name=self.source.config.name,
                stream_name=self.source.config.stream,
                job_id=job_id,
                total_records=job.total_records_to_fetch,
                iteration=cursor_from_db.to_source_iteration + 1,
                rows_fetched=self.backend.get_number_of_written_rows_for_job(job_id=job_id),
                pagination={} if source_exhausted else json.loads(cursor_from_db.pagination),
            )
            if source_exhausted:
                logger.info(f"Job {job_id} already fetched everything, only its publication is left.")
        else:
            # Get the total number of records
            total_records = self.source.get_total_records_count()
            # Initialize the cursor
            cursor = Cursor(
                source_name=self.source.config.name,
                stream_name=self.source.config.stream,
                job_id=job_id,
                total_records=total_records,
            )
        return cursor

    def handle_max_iterations(self, cursor: Cursor) -> bool:
        """Handle the case where the max_iterations is reached for the current cursor
        If max_iterations is reached return True
        Else return False
        """
        if self.source.config.max_iterations and cursor.iteration > self.source.config.max_iterations:
            logger.warning(
                f"Max iteration of {self.source.config.max_iterations} reached for this cursor, terminating ..."
            )
            return True
        return False

    def is_queue_full(self, cursor: Cursor) -> Tuple[bool, int, int]:
        """Handle the case where the queue is full
        If the queue is full return True, 0, 0
        Else return False, int[queue_size], int[approximate_nb_records_in_queue]
        """
        queue_size = self.queue.get_size()

        if not isinstance(queue_size, int):
            return False, 0, 0

        if not isinstance(cursor.avg_records_per_iteration, int):
            return False, 0, 0

        approximate_nb_records_in_queue = queue_size * cursor.avg_records_per_iteration

        if approximate_nb_records_in_queue >= self.queue.config.max_nb_messages:
            return True, queue_size, approximate_nb_records_in_queue

        max_bytes = self.queue.config.max_bytes
        if max_bytes and self._iterations_put and queue_size * self._bytes_put / self._iterations_put >= max_bytes:
            return True, queue_size, approximate_nb_records_in_queue

        return False, queue_size, approximate_nb_records_in_queue

    def run(
        self, job_id: int, stop_event: Union[multiprocessing.synchronize.Event, threading.Event]
    ) -> PipelineReturnStatus:
        return_value: PipelineReturnStatus = PipelineReturnStatus.SUCCESS

        # Init queue
        try:
            self.queue.connect()
        except Exception as e:
            logger.error(
                f"Error while connecting to the queue: {e} for job_id {job_id}"
                f"Check the queue error logs for more details."
            )
            return PipelineReturnStatus.QUEUE_ERROR

        # Get or create the cursor
        try:
            cursor = self.get_or_create_cursor(job_id=job_id, session=self.backend.session)
        except Exception as e:
            logger.error(traceback.format_exc())
            logger.error(
                f"Error while getting or creating cursor: {e} for job_id {job_id}"
                f"Check the backend error logs for more details."
            )
            logger.info("Terminating destination ...")
            self.queue.terminate(iteration=0, success=False)
            return PipelineReturnStatus.BACKEND_ERROR

        # Handle incremental sync mode
        source_incremental_state = None
        previous_state = {}
        next_state = None
        is_incremental = self.bizon_config.source.sync_mode == SourceSyncModes.INCREMENTAL

        if is_incremental and self.bizon_config.source.reset:
            # Stream reset: deliberately ignore the watermark and re-pull everything. The destination
            # replaces its table for this run, and the next run picks this job up as its new watermark.
            logger.info("Stream reset: re-fetching the full stream, the destination table will be replaced.")
            is_incremental = False

        elif is_incremental:
            # Get the last successful job to determine last_run timestamp
            last_successful_job = self.backend.get_last_successful_stream_job(
                name=self.bizon_config.job_name,
                source_name=self.bizon_config.source.name,
                stream_name=self.bizon_config.source.stream,
            )

            if last_successful_job:
                if last_successful_job.incremental_state:
                    previous_state = json.loads(last_successful_job.incremental_state)

                source_incremental_state = SourceIncrementalState(
                    last_run=last_successful_job.created_at,
                    state=previous_state,
                    cursor_field=self.bizon_config.source.cursor_field,
                    run_started_at=self.backend.get_stream_job_by_id(job_id=job_id).created_at,
                )
                logger.info(
                    f"Incremental sync: fetching records after {source_incremental_state.last_run} "
                    f"using cursor_field: {source_incremental_state.cursor_field}"
                )
            else:
                # First incremental run - fall back to full refresh behavior
                logger.info(
                    "Incremental sync: No previous successful job found. "
                    "Falling back to full refresh behavior for first run."
                )
                is_incremental = False

        if cursor.is_finished:
            # Keep the state the interrupted run persisted rather than carrying the previous job's forward.
            persisted_state = self.backend.get_stream_job_by_id(job_id=job_id).incremental_state
            next_state = json.loads(persisted_state) if persisted_state else None

        while not cursor.is_finished:
            if stop_event.is_set():
                logger.info("Stop event is set, terminating producer ...")
                return PipelineReturnStatus.KILLED_BY_RUNNER

            timestamp_start_iteration = datetime.now(tz=UTC)

            # Handle the case where last cursor already reach max_iterations
            terminate = self.handle_max_iterations(cursor)
            if terminate:
                break

            # Check if we need to create a new cursor in the DB
            if cursor.iteration % self.backend.config.syncCursorInDBEvery == 0:
                # Create a new cursor in the DB
                try:
                    self.backend.create_source_cursor(
                        job_id=job_id,
                        name=self.bizon_config.job_name,
                        source_name=self.source.config.name,
                        stream_name=self.source.config.stream,
                        iteration=cursor.iteration,
                        rows_fetched=cursor.rows_fetched,
                        next_pagination=cursor.pagination,
                        cursor_status=CursorStatus.PULLING,
                    )
                except Exception as e:
                    logger.error(traceback.format_exc())
                    logger.error(
                        f"Error while creating cursor in the DB: {e} for iteration {cursor.iteration}"
                        f"Check the backend error logs for more details."
                    )
                    return_value = PipelineReturnStatus.BACKEND_ERROR
                    break

            # Get current time, we consider this as the time the data was extracted
            extracted_at = datetime.now(tz=UTC)

            # Check if queue is full, we wait a random time and retry
            is_queue_full, queue_size, approximate_nb_records_in_queue = self.is_queue_full(cursor)
            if is_queue_full:
                QUEUE_FULL_WAITING_TIME = 2
                logger.warning(
                    f"Queue is full contains {queue_size} iterations with {approximate_nb_records_in_queue} records, waiting {QUEUE_FULL_WAITING_TIME} seconds before retrying..."
                )
                sleep(QUEUE_FULL_WAITING_TIME)
                continue

            # Get the next data
            try:
                if is_incremental and source_incremental_state:
                    # Use incremental fetching with get_records_after
                    source_iteration = self.source.get_records_after(
                        source_state=source_incremental_state,
                        pagination=cursor.pagination,
                    )
                else:
                    # Use standard fetching with get
                    source_iteration = self.source.get(pagination=cursor.pagination)
            except Exception as e:
                logger.error(traceback.format_exc())
                logger.error(
                    f"Error while fetching data from source: {e} for iteration first iteration {cursor.iteration}"
                    f"Check the backend error logs for more details."
                )
                return_value = PipelineReturnStatus.SOURCE_ERROR
                break

            if source_iteration.next_state is not None:
                next_state = source_iteration.next_state

            # Put the data in the queue
            try:
                self._bytes_put += self.queue.put(
                    source_iteration=source_iteration,
                    iteration=cursor.iteration,
                    extracted_at=extracted_at,
                )
                self._iterations_put += 1
            except QueuePutInterrupted:
                logger.info("Stop event is set while waiting for space in the queue, terminating producer ...")
                return PipelineReturnStatus.KILLED_BY_RUNNER
            except Exception as e:
                logger.error(traceback.format_exc())
                logger.error(
                    f"Error while putting data in the queue: {e} for iteration {cursor.iteration}"
                    f"Check the queue error logs for more details."
                )
                return_value = PipelineReturnStatus.QUEUE_ERROR
                break

            # Update the cursor state
            try:
                cursor.update_state(
                    pagination_dict=source_iteration.next_pagination, nb_records_fetched=len(source_iteration.records)
                )
            except Exception as e:
                logger.error(traceback.format_exc())
                logger.error(
                    f"Error while updating cursor state: {e} for iteration {cursor.iteration}"
                    f"Check the source error logs for more details."
                )
                return_value = PipelineReturnStatus.SOURCE_ERROR
                break

            # Items in queue
            items_in_queue = f"{self.queue.get_size()} items in queue." if self.queue.get_size() else ""

            logger.info(
                f"Iteration {cursor.iteration} finished in {datetime.now(tz=UTC) - timestamp_start_iteration}. {items_in_queue}"
            )

        # Must land before terminate(): the consumer marks the job SUCCEEDED on that signal, and from then
        # on the next run reads this row's state. Carrying the previous state forward keeps a run that
        # emitted none from wiping it.
        state_to_persist = next_state if next_state is not None else previous_state
        if return_value == PipelineReturnStatus.SUCCESS and state_to_persist:
            try:
                self.backend.update_stream_job_incremental_state(job_id=job_id, state=state_to_persist)
            except Exception as e:
                logger.error(traceback.format_exc())
                logger.error(f"Error while persisting the incremental state: {e} for job_id {job_id}")
                return_value = PipelineReturnStatus.BACKEND_ERROR

        # The consumer publishes on this signal, so it has to carry how the producer exited.
        # Terminating unconditionally with "success" is what let a source error still copy the
        # partial staging table over the destination with WRITE_TRUNCATE.
        success = return_value == PipelineReturnStatus.SUCCESS
        logger.info(f"Terminating destination (success={success}) ...")

        try:
            self.queue.terminate(iteration=cursor.iteration, success=success)
        except QueuePutInterrupted:
            logger.info("Stop event is set while waiting to send the termination signal, terminating producer ...")
            return_value = PipelineReturnStatus.KILLED_BY_RUNNER if success else return_value
        except Exception as e:
            logger.error(traceback.format_exc())
            logger.error(
                f"Error while terminating the queue: {e} for iteration {cursor.iteration}"
                f"Check the queue error logs for more details."
            )
            # Prevent masking any previous error
            return_value = (
                PipelineReturnStatus.QUEUE_ERROR if return_value == PipelineReturnStatus.SUCCESS else return_value
            )

        return return_value
