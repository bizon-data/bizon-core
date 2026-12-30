import random
import time
from multiprocessing import Queue
from typing import Union

from loguru import logger

from bizon.destination.destination import AbstractDestination
from bizon.engine.queue.config import (
    QUEUE_TERMINATION,
    QUEUE_TERMINATION_ERROR,
    QueueMessage,
)
from bizon.engine.queue.queue import AbstractQueue, AbstractQueueConsumer, QueuePutInterrupted
from bizon.monitoring.monitor import AbstractMonitor
from bizon.source.models import SourceIteration
from bizon.transform.transform import Transform

from .config import PythonQueueConfigDetails
from .consumer import PythonQueueConsumer


class PythonQueue(AbstractQueue):
    def __init__(self, config: PythonQueueConfigDetails, **kwargs) -> None:
        super().__init__(config)
        self.config: PythonQueueConfigDetails = config

        assert "queue" in kwargs, "queue param passed in kwargs is required for PythonQueue"
        self.queue: Queue = kwargs["queue"]
        self.stop_event = kwargs.get("stop_event")

    def connect(self):
        # No connection to establish for PythonQueue
        pass

    def get_consumer(
        self,
        destination: AbstractDestination,
        transform: Transform,
        monitor: AbstractMonitor,
    ) -> AbstractQueueConsumer:
        return PythonQueueConsumer(
            config=self.config,
            queue=self.queue,
            destination=destination,
            transform=transform,
            monitor=monitor,
        )

    def put_queue_message(self, queue_message: QueueMessage):
        # Poll in a loop, not by recursion: a consumer stalled for ~1000 polls (minutes) hit RecursionError.
        if self.queue.full():
            logger.warning("Queue is full, waiting for consumer to consume data")
            while self.queue.full():
                if self.stop_event is not None and self.stop_event.is_set():
                    raise QueuePutInterrupted("Stop event is set while the queue is full")
                time.sleep(random.random())
        self.queue.put(queue_message)
        logger.debug(f"Putting data from iteration {queue_message.iteration} items in queue)")

    def get(self) -> QueueMessage:
        while self.queue.empty():
            logger.debug("Queue is empty, waiting for producer to produce data")
            time.sleep(random.random())
        queue_message: QueueMessage = self.queue.get()
        logger.debug(f"Got {queue_message.df_source_records.height} records from queue")
        return queue_message

    def get_size(self) -> Union[int, None]:
        if hasattr(self.queue, "qsize"):
            return self.queue.qsize()
        return None

    def terminate(self, iteration: int, success: bool = True) -> bool:
        self.put(
            source_iteration=SourceIteration(next_pagination={}, records=[]),
            iteration=iteration,
            signal=QUEUE_TERMINATION if success else QUEUE_TERMINATION_ERROR,
        )
        logger.info(f"Sent termination signal to destination (success={success}).")
        return True
