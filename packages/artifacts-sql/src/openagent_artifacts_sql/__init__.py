"""Optional, transactional SQL storage for bounded session output attachments."""

from collections.abc import Mapping
from contextlib import asynccontextmanager
from hashlib import sha256
import re

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from openagent_core.artifacts import ArtifactContent
from openagent_core.object_artifacts import SqlObjectArtifacts, artifact_chunk_key, objects
from openagent_core.runtime import current_execution_context, current_run_id

__all__ = ["SqlSessionFiles"]

_MAX_FILE = 10 << 20
_CHUNKS = sa.Table(
    "oa_session_file_chunks", sa.MetaData(),
    sa.Column("key", sa.String(136), primary_key=True),
    sa.Column("tenant", sa.Text, nullable=False, index=True),
    sa.Column("data", sa.LargeBinary, nullable=False),
)


class _Transaction:
    """Join Core's publication transaction to the transaction storing the chunks."""

    def __init__(self, connection):
        self.connection = connection
        self.dialect = connection.dialect

    @asynccontextmanager
    async def begin(self):
        yield self.connection


class _Chunks:
    def __init__(self, engine, *, transaction=None):
        self.engine = engine
        self.transaction = transaction

    async def put(self, key, data):
        context = current_execution_context()
        if self.transaction is None or context is None or not current_run_id():
            raise PermissionError("A running output publication is required")
        digest = sha256(data).hexdigest()
        if key != artifact_chunk_key(context.tenant_id, context.agent_id, digest):
            raise PermissionError("Invalid output chunk scope")
        insert = pg_insert if self.engine.dialect.name == "postgresql" else sqlite_insert
        stmt = insert(_CHUNKS).values(key=key, tenant=context.tenant_id, data=data)
        result = await self.transaction.scalar(
            stmt.on_conflict_do_nothing(index_elements=[_CHUNKS.c.key]).returning(_CHUNKS.c.key))
        if result is None:
            existing = await self.transaction.scalar(
                sa.select(_CHUNKS.c.data).filter_by(key=key, tenant=context.tenant_id))
            if existing != data:
                raise IOError("Stored file chunk differs")

    async def get(self, key, size):
        async with self.engine.connect() as connection:
            data = await connection.scalar(sa.select(_CHUNKS.c.data).filter_by(key=key))
        if data is None or len(data) != size:
            raise IOError("Missing or incomplete file chunk")
        return bytes(data)


class SqlSessionFiles(SqlObjectArtifacts):
    """A Core output publisher for one private, host-selected SQL namespace."""

    def __init__(self, engine, authorizer, *, schema=None, max_bytes=_MAX_FILE, chunk_bytes=1 << 20):
        if type(max_bytes) is not int or not 1 <= max_bytes <= _MAX_FILE or type(chunk_bytes) is not int:
            raise ValueError("Invalid file or chunk limit")
        if schema is not None:
            if (engine.dialect.name != "postgresql" or not isinstance(schema, str)
                    or not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", schema)):
                raise ValueError("Expected a private PostgreSQL schema name")
            engine = engine.execution_options(schema_translate_map={None: schema})
        super().__init__(engine, _Chunks(engine), authorizer, max_bytes=max_bytes, chunk_bytes=chunk_bytes)
        # Bind erasure statements to the same schema even when the caller supplies
        # its own connection. Do not change the connection's search path.
        tables = sa.MetaData()
        self._erase_tables = tuple(table.to_metadata(tables, schema=schema) for table in (objects, _CHUNKS))

    async def initialize(self):
        async with self.engine.begin() as connection:
            for table in (objects, _CHUNKS):
                await connection.run_sync(lambda sync: table.create(sync, checkfirst=True))

    async def upload(self, *args, **kwargs):
        raise PermissionError("Use a separate ingress store for uploads")

    async def publish_stream(self, context, source, *, filename, mime_type):
        if current_execution_context() != context or not current_run_id():
            raise PermissionError("A running session is required")
        async with self.engine.begin() as connection:
            # Delegate admission, digesting, audience rules and index creation to
            # Core. Refusal or cancellation rolls back all newly staged chunks.
            publisher = SqlObjectArtifacts(
                _Transaction(connection), _Chunks(self.engine, transaction=connection), self.authorizer,
                chunk_bytes=self.chunk_bytes, max_bytes=self.max_bytes,
            )
            return await publisher.publish_stream(context, source, filename=filename, mime_type=mime_type)

    async def _selected(self, runtime, context, run_id, artifact_id):
        answer = await runtime.final_answer(run_id, context)
        if answer.run_id != run_id or not answer.segment_run_id or not answer.final_answer:
            raise LookupError("No completed answer")
        item = next((entry for entry in answer.final_answer.get("attachments", ())
                     if isinstance(entry, Mapping) and entry.get("artifact_id") == artifact_id), None)
        if item is None:
            raise LookupError("File not selected for this answer")
        ref = await self.resolve_session_output(context, answer.segment_run_id, artifact_id)
        if any(item.get(key) != ref[key] for key in ("filename", "mime_type", "sha256", "size_bytes")):
            raise LookupError("Answer and published file differ")
        return ref

    async def read_final_attachment(self, runtime, context, run_id, artifact_id) -> ArtifactContent:
        """Verify the attested final selection and live authorization before and after reading."""
        before = await self._selected(runtime, context, run_id, artifact_id)
        value = await self.read(context, artifact_id=artifact_id)
        if await self._selected(runtime, context, run_id, artifact_id) != before:
            raise LookupError("Answer changed while reading")
        return value

    async def erase_tenant(self, tenant_id, *, connection=None):
        """Host lifecycle hook. Revoke publication and stop tenant runs before erasing."""
        if not isinstance(tenant_id, str) or not tenant_id.strip():
            raise ValueError("A tenant ID is required")
        if connection is None:
            async with self.engine.begin() as transaction:
                return await self.erase_tenant(tenant_id, connection=transaction)
        if not connection.in_transaction():
            raise ValueError("A caller-owned transaction is required")
        for table in self._erase_tables:
            await connection.execute(table.delete().where(table.c.tenant == tenant_id))
