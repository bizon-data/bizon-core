import json
import re
from datetime import datetime
from typing import Optional, Union

from loguru import logger
from pytz import UTC
from sqlalchemy import Result, Select, create_engine, func, inspect, select, text, update
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, scoped_session, sessionmaker

from bizon.engine.backend.backend import AbstractBackend, BackendSchemaMissingError
from bizon.engine.backend.config import BackendTypes
from bizon.engine.backend.models import (
    TABLE_DESTINATION_CURSOR,
    TABLE_SOURCE_CURSOR,
    TABLE_STREAM_INFO,
    TABLE_STREAM_RESET,
    Base,
    CursorStatus,
    DestinationCursor,
    JobStatus,
    SourceCursor,
    StreamJob,
    StreamReset,
)

from .config import (
    BIGQUERY_LOCATION_PATTERN,
    BigQueryConfigDetails,
    PostgresConfigDetails,
    SQLiteConfigDetails,
)

_BIGQUERY_IDENTIFIER_PATTERN = r"[A-Za-z0-9_-]+"


def build_bigquery_create_schema_sql(project: str, dataset: str, location: Optional[str], preparer) -> str:
    """Build BigQuery's CREATE SCHEMA DDL.

    Hand-built rather than `sqlalchemy.schema.CreateSchema`, which cannot carry OPTIONS(location=...)
    - and a dataset's location is fixed at creation. Identifiers are re-validated here because the
    generic preparer escapes by doubling quotes, which is not BigQuery's rule.
    """
    for identifier in (project, dataset):
        if not re.fullmatch(_BIGQUERY_IDENTIFIER_PATTERN, identifier):
            raise ValueError(f"Invalid BigQuery identifier {identifier!r} in the backend config")

    qualified = f"{preparer.quote_identifier(project)}.{preparer.quote_identifier(dataset)}"

    if not location:
        return f"CREATE SCHEMA IF NOT EXISTS {qualified}"

    if not re.fullmatch(BIGQUERY_LOCATION_PATTERN, location):
        raise ValueError(f"Invalid BigQuery location {location!r}")

    return f"CREATE SCHEMA IF NOT EXISTS {qualified} OPTIONS(location='{location}')"


class SQLAlchemyBackend(AbstractBackend):
    def __init__(self, config: Union[PostgresConfigDetails, SQLiteConfigDetails], type: BackendTypes, **kwargs):
        super().__init__(config, type)

        self._engine = None

        self.config: Union[
            PostgresConfigDetails,
            SQLiteConfigDetails,
            BigQueryConfigDetails,
        ] = config

        self.kwargs = kwargs
        self.session = self.get_session()

    def get_session(self) -> Session:
        """yields a SQLAlchemy connection"""
        engine = self.get_engine()
        session_ = scoped_session(
            sessionmaker(
                bind=engine,
                expire_on_commit=False,
            )
        )

        return session_

    def _get_engine_bigquery(self) -> Engine:
        # Dropped during validation until the config annotation was fixed, so it has never
        # authenticated anything; honouring it now would move pipelines off the ADC they run on today.
        if self.config.service_account_key:
            logger.warning(
                "engine.backend.config.service_account_key is ignored: the BigQuery backend "
                "authenticates with Application Default Credentials."
            )

        kwargs = {}

        # Pin the job location only when asked for: unset keeps the client's own inference.
        if self.config.schema_location:
            kwargs["location"] = self.config.schema_location

        if self.config.reservation:
            from google.cloud.bigquery import QueryJobConfig

            kwargs["execution_options"] = {"job_config": QueryJobConfig(reservation=self.config.reservation)}

        return create_engine(
            f"bigquery://{self.config.database}/{self.config.schema_name}",
            echo=self.config.echoEngine,
            **kwargs,
        )

    def _get_engine_postgres(self) -> Engine:
        return create_engine(
            f"postgresql+psycopg2://{self.config.username}:{self.config.password}@{self.config.host}:{self.config.port}/{self.config.database}",
            echo=self.config.echoEngine,
        )

    def _get_engine_sqlite(self) -> Engine:
        return create_engine(
            f"sqlite:///{self.config.database}.sqlite3",
            connect_args={"check_same_thread": False, "timeout": 30},
            pool_size=5,  # Adjust based on expected concurrency
            pool_pre_ping=True,  # Ensures connections are alive
        )

    def _get_engine(self) -> Engine:
        if self.type == BackendTypes.BIGQUERY:
            return self._get_engine_bigquery()

        # Postgres
        if self.type == BackendTypes.POSTGRES:
            return self._get_engine_postgres()

        # SQLite in a file, ok for small tests
        if self.type == BackendTypes.SQLITE:
            return self._get_engine_sqlite()

        # ONLY FOR UNIT TESTS: SQLite in memory
        if self.type == BackendTypes.SQLITE_IN_MEMORY:
            return create_engine(
                "sqlite:///:memory:",
                echo=self.config.echoEngine,
                connect_args={"check_same_thread": False},
            )

        raise Exception(f"Unsupported database type {self.type}")

    def _schema_exists(self) -> bool:
        with self.get_engine().connect() as connection:
            return inspect(connection).has_schema(self.config.schema_name)

    def _schema_missing_message(self) -> str:
        if self.type == BackendTypes.BIGQUERY:
            return (
                f"BigQuery dataset {self.config.database}.{self.config.schema_name} does not exist. "
                f"Create it manually, or set `create_schema: true` (and `schema_location`) on the "
                f"engine.backend config. The destination's `create_dataset` does not cover it: the "
                f"backend runs before any destination code."
            )
        return (
            f"Schema or dataset {self.config.schema_name} does not exist in the database, you need to create it first."
        )

    def _execute_create_schema(self, statement):
        # begin(), not connect(): SQLAlchemy 2.0 is commit-as-you-go, so DDL on a bare connection is
        # rolled back when the block exits.
        with self.get_engine().begin() as connection:
            connection.execute(statement)

    def _create_bigquery_dataset(self):
        logger.warning(
            f"Creating BigQuery dataset {self.config.database}.{self.config.schema_name} in "
            f"{self.config.schema_location or 'BigQuery default location'}. A dataset's location cannot "
            f"be changed afterwards - set `schema_location` if this is not where it belongs."
        )

        statement = text(
            build_bigquery_create_schema_sql(
                project=self.config.database,
                dataset=self.config.schema_name,
                location=self.config.schema_location,
                preparer=self.get_engine().dialect.identifier_preparer,
            )
        )

        # Same race as create_all_tables: IF NOT EXISTS does not make inspect-then-create atomic, and
        # pipelines sharing a dataset start on the same cron. Losing is the outcome we wanted.
        try:
            self._execute_create_schema(statement)
        except SQLAlchemyError:
            if not self._schema_exists():
                raise
            logger.debug("Lost a concurrent dataset creation race; the dataset exists, continuing.")

    def _ensure_schema_exists(self):
        """Make sure the backend's schema exists, creating it when the config allows it."""
        if self.type in [BackendTypes.SQLITE, BackendTypes.SQLITE_IN_MEMORY]:
            logger.warning("SQLite does not support schemas")
            return

        if self._schema_exists():
            return

        # BigQuery only: on Postgres the state tables are created in the connection's search_path, not
        # in `schema_name`, so creating that schema would not be where they land.
        if self.type == BackendTypes.BIGQUERY and self.config.create_schema:
            self._create_bigquery_dataset()
            return

        message = self._schema_missing_message()
        logger.error(message)
        raise BackendSchemaMissingError(message)

    def _check_schema_exist(self):
        """Deprecated alias for `_ensure_schema_exists`."""
        self._ensure_schema_exists()

    def get_engine(self) -> Engine:
        """Return the SQLAlchemy engine"""
        if not self._engine:
            self._engine = self._get_engine()

        return self._engine

    #### INIT DATABASE ####

    def _missing_tables(self) -> list[str]:
        """Return the state tables that do not exist yet."""
        inspector = inspect(self.get_engine())
        return [
            table
            for table in (TABLE_STREAM_INFO, TABLE_SOURCE_CURSOR, TABLE_DESTINATION_CURSOR, TABLE_STREAM_RESET)
            if not inspector.has_table(table)
        ]

    def create_all_tables(self):
        engine = self.get_engine()

        # `create_all` inspects before creating (checkfirst=True), but inspect-then-create is not
        # atomic: pipelines sharing a schema and starting on the same cron all see a table missing,
        # all issue CREATE TABLE, and every process but one fails with "Already Exists" (409 on
        # BigQuery, DuplicateTable on Postgres). Losing that race is not an error - the table existing
        # is the outcome we wanted - so re-inspect and only re-raise if something is genuinely missing.
        # Checked generically rather than by catching a dialect-specific exception, since this adapter
        # also serves SQLite and Postgres and must not import the BigQuery client libraries.
        try:
            Base.metadata.create_all(engine)
        except SQLAlchemyError:
            missing = self._missing_tables()
            if missing:
                raise
            logger.debug("Lost a concurrent state-table creation race; all tables exist, continuing.")

    def drop_all_tables(self):
        engine = self.get_engine()
        Base.metadata.drop_all(engine)

    def check_prerequisites(self) -> bool:
        """Make sure the backend is usable, and report whether its tables already exist.

        Raises if the schema is missing and the config does not allow creating it. Returns True when
        every state table is present, False when some are missing - they will be created next.
        """

        self._ensure_schema_exists()

        missing = self._missing_tables()

        for table in missing:
            logger.info(f"Table {table} does not exist in the database, we will create it")

        all_entities_exist = not missing

        return all_entities_exist

    def _add_and_commit(self, obj, session: Optional[Session] = None):
        """Add the object to the session and commit it, return its ID"""
        session = session or self.session
        session.add(obj)
        session.commit()
        return obj

    def _execute(self, select: Select, session: Optional[Session] = None) -> Result:
        session = session or self.session
        result = session.execute(select)
        session.commit()
        return result

    #### STREAM JOB ####

    def create_stream_job(
        self,
        name: str,
        source_name: str,
        stream_name: str,
        sync_mode: str,
        total_records_to_fetch: Optional[int] = None,
        job_status: JobStatus = JobStatus.STARTED,
        session: Optional[Session] = None,
    ) -> StreamJob:
        """Create new StreamJob record in dbt and return its ID"""

        new_stream_job = StreamJob(
            name=name,
            source_name=source_name,
            stream_name=stream_name,
            sync_mode=sync_mode,
            total_records_to_fetch=total_records_to_fetch,
            status=job_status,
        )
        new_stream_job = self._add_and_commit(new_stream_job, session=session)
        logger.debug(f"New streamJob has been created: {new_stream_job}")
        return new_stream_job

    def update_stream_job_status(
        self, job_id: str, job_status: JobStatus, error_message: Optional[str] = None, session: Optional[Session] = None
    ):
        """Update the status of the stream job with the given id"""
        stmt = (
            update(StreamJob)
            .where(StreamJob.id == job_id)
            .values(status=job_status, error_message=error_message, updated_at=datetime.now(tz=UTC))
            .execution_options(synchronize_session="fetch")
        )
        self._execute(stmt, session=session)

    def update_stream_job_incremental_state(self, job_id: str, state: dict, session: Optional[Session] = None):
        """Persist the source state the next incremental run will receive"""
        stmt = (
            update(StreamJob)
            .where(StreamJob.id == job_id)
            .values(incremental_state=json.dumps(state), updated_at=datetime.now(tz=UTC))
            .execution_options(synchronize_session="fetch")
        )
        self._execute(stmt, session=session)

    def get_stream_job_by_id(self, job_id: str, session: Optional[Session] = None) -> Optional[StreamJob]:
        """Get the job by its ID"""

        smt = select(StreamJob).filter(
            StreamJob.id == job_id,
        )

        results = self._execute(smt, session=session).one_or_none()

        if results:
            return results[0]
        logger.warning(f"No job found for id={job_id}")
        return None

    def get_running_stream_job(
        self, name: str, source_name: str, stream_name: str, session: Optional[Session] = None
    ) -> Optional[StreamJob]:
        """Get the StreamJob for the given source and stream name"""

        query = select(StreamJob).filter(
            StreamJob.name == name,
            StreamJob.source_name == source_name,
            StreamJob.stream_name == stream_name,
            StreamJob.status == JobStatus.RUNNING,
        )

        job = self._execute(query, session=session).scalar_one_or_none()

        if job:
            return job

        logger.info(f"No running job found for source={source_name} stream={stream_name}")
        return None

    def get_last_successful_stream_job(self, name: str, source_name: str, stream_name: str, session=None):
        """Get the job id for the given source and stream name"""

        query = (
            select(StreamJob)
            .filter(
                StreamJob.name == name,
                StreamJob.source_name == source_name,
                StreamJob.stream_name == stream_name,
                StreamJob.status == JobStatus.SUCCEEDED,
            )
            .order_by(StreamJob.created_at.desc())
            .limit(1)
        )

        job = self._execute(query, session=session).scalar_one_or_none()

        if job:
            return job

        logger.info(f"No last successful job found for source={source_name} stream={stream_name}")
        return None

    #### STREAM RESET ####

    def create_stream_reset(
        self, name: str, source_name: str, stream_name: str, session: Optional[Session] = None
    ) -> StreamReset:
        """Record a pending reset request for the given stream and return it"""

        new_stream_reset = StreamReset(name=name, source_name=source_name, stream_name=stream_name)
        new_stream_reset = self._add_and_commit(new_stream_reset, session=session)
        logger.debug(f"New stream reset has been requested: {new_stream_reset}")
        return new_stream_reset

    def get_pending_stream_reset(
        self, name: str, source_name: str, stream_name: str, session: Optional[Session] = None
    ) -> Optional[StreamReset]:
        """Get the most recent reset request for the given stream that no run has consumed yet"""

        query = (
            select(StreamReset)
            .filter(
                StreamReset.name == name,
                StreamReset.source_name == source_name,
                StreamReset.stream_name == stream_name,
                StreamReset.consumed_at.is_(None),
            )
            .order_by(StreamReset.requested_at.desc())
            .limit(1)
        )

        return self._execute(query, session=session).scalar_one_or_none()

    def get_stream_reset_by_job_id(self, job_id: str, session: Optional[Session] = None) -> Optional[StreamReset]:
        """Get the reset request consumed by the given job, if that job is a reset job"""

        query = select(StreamReset).filter(StreamReset.consumed_by_job_id == job_id).limit(1)
        return self._execute(query, session=session).scalar_one_or_none()

    def consume_stream_reset(self, reset_id: str, job_id: str, session: Optional[Session] = None):
        """Mark the reset request as consumed by the given job"""

        stmt = (
            update(StreamReset)
            .where(StreamReset.id == reset_id)
            .values(consumed_at=datetime.now(tz=UTC), consumed_by_job_id=job_id)
            .execution_options(synchronize_session="fetch")
        )
        self._execute(stmt, session=session)

    def cancel_pending_stream_resets(
        self, name: str, source_name: str, stream_name: str, session: Optional[Session] = None
    ) -> int:
        """Retire every pending reset request for the given stream, return how many were retired"""

        # consumed_at without a consumed_by_job_id is what distinguishes a cancelled request from one
        # a run actually picked up.
        stmt = (
            update(StreamReset)
            .where(
                StreamReset.name == name,
                StreamReset.source_name == source_name,
                StreamReset.stream_name == stream_name,
                StreamReset.consumed_at.is_(None),
            )
            .values(consumed_at=datetime.now(tz=UTC))
            .execution_options(synchronize_session="fetch")
        )
        return self._execute(stmt, session=session).rowcount

    #### SOURCE CURSOR ####

    def create_source_cursor(
        self,
        job_id: str,
        name: str,
        source_name: str,
        stream_name: str,
        iteration: int,
        rows_fetched: int,
        next_pagination: dict,
        cursor_status: CursorStatus = CursorStatus.STARTED,
        error_message: Optional[str] = None,
        session: Optional[Session] = None,
    ) -> str:
        """Create a new SourceCursor record in db and return its ID"""
        new_source_cursor = SourceCursor(
            job_id=job_id,
            name=name,
            source_name=source_name,
            stream_name=stream_name,
            iteration=iteration,
            rows_fetched=rows_fetched,
            next_pagination=json.dumps(next_pagination),
            status=cursor_status,
            error_message=error_message,
        )
        new_source_cursor_id = self._add_and_commit(new_source_cursor, session=session).id
        logger.debug(f"New streamCursor has been created with id={new_source_cursor_id}")
        return new_source_cursor_id

    def update_source_cursor_status(
        self,
        cursor_id: str,
        cursor_status: CursorStatus,
        error_message: Optional[str] = None,
        session: Optional[Session] = None,
    ):
        """Update the status of the stream cursor with the given id"""
        stmt = (
            update(SourceCursor)
            .where(SourceCursor.id == cursor_id)
            .values(status=cursor_status, error_message=error_message, updated_at=datetime.now(tz=UTC))
            .execution_options(synchronize_session="fetch")
        )
        self._execute(stmt, session=session)

    def get_source_cursor_by_id(self, cursor_id: str, session: Optional[Session] = None) -> Optional[SourceCursor]:
        """Get the cursor by its ID"""

        smt = select(SourceCursor).filter(
            SourceCursor.id == cursor_id,
        )

        results = self._execute(smt, session=session).one_or_none()
        if results:
            return results[0]
        logger.warning(f"No cursor found for id={cursor_id}")
        return None

    def get_last_cursor_by_job_id(self, job_id: str, session: Optional[Session] = None) -> Optional[DestinationCursor]:
        """Get the last cursor we should start source from for the given job id"""

        smt = (
            select(DestinationCursor)
            .filter(
                DestinationCursor.job_id == job_id,
                DestinationCursor.success == True,  # noqa
            )
            .order_by(DestinationCursor.to_source_iteration.desc())
        )

        results = self._execute(smt, session=session).first()
        if results:
            return results[0]

        logger.warning(f"No last cursor found for job_id={job_id}")
        return None

    def get_last_source_cursor_by_stream_and_iteration(
        self, name: str, source_name: str, stream_name: str, iteration: int, session: Optional[Session] = None
    ) -> Optional[SourceCursor]:
        """Get the last cursor for the given stream and iteration"""

        smt = (
            select(SourceCursor)
            .filter(
                SourceCursor.name == name,
                SourceCursor.source_name == source_name,
                SourceCursor.stream_name == stream_name,
                SourceCursor.iteration == iteration,
            )
            .order_by(SourceCursor.created_at.desc())
        )

        results = self._execute(smt, session=session).first()
        if results:
            return results[0]

        logger.warning(f"No last cursor found for source={source_name} stream={stream_name} iteration={iteration}")
        return None

    def create_destination_cursor(
        self,
        job_id: str,
        name: str,
        source_name: str,
        stream_name: str,
        destination_name: str,
        from_source_iteration: int,
        to_source_iteration: int,
        rows_written: int,
        success: bool,
        pagination: Optional[dict] = None,
        session: Session | None = None,
    ) -> DestinationCursor:
        destination_cursor = DestinationCursor(
            name=name,
            source_name=source_name,
            stream_name=stream_name,
            destination_name=destination_name,
            job_id=job_id,
            from_source_iteration=from_source_iteration,
            to_source_iteration=to_source_iteration,
            rows_written=rows_written,
            pagination=json.dumps(pagination) if pagination else None,
            success=success,
        )
        new_destination_cursor = self._add_and_commit(destination_cursor, session=session)
        logger.debug(f"New Destination Cursor has been created: {new_destination_cursor}")
        return new_destination_cursor

    def get_destination_cursor_by_id(
        self, cursor_id: str, session: Optional[Session] = None
    ) -> Optional[DestinationCursor]:
        """Get the destination cursor by its ID"""
        smt = select(DestinationCursor).filter(
            DestinationCursor.id == cursor_id,
        )
        results = self._execute(smt, session=session).one_or_none()

        if results:
            return results[0]
        logger.warning(f"No job found for id={cursor_id}")
        return None

    def get_number_of_written_rows_for_job(self, job_id: str, session: Optional[Session] = None) -> Optional[int]:
        """Get the number of written rows for the given job"""
        smt = select(func.sum(DestinationCursor.rows_written)).filter(
            DestinationCursor.job_id == job_id,
            DestinationCursor.success == True,  # noqa
        )
        results = self._execute(smt, session=session).one_or_none()
        if results:
            return results[0]
        else:
            raise Exception(f"No rows written found for job_id={job_id}")
