"""Common MongoDB transaction and cursor primitives."""

from __future__ import annotations

from base64 import urlsafe_b64decode, urlsafe_b64encode
from datetime import datetime, timezone
from hashlib import sha256
import json

from pymongo import ReadPreference, timeout
from pymongo.errors import DuplicateKeyError
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

from openagent_core.contracts import canonical_json

MAJORITY = WriteConcern(w="majority")
SNAPSHOT = ReadConcern("snapshot")


class MongoTransactions:
    def __init__(self, database):
        self.database = database.with_options(
            read_concern=ReadConcern("majority"),
            write_concern=MAJORITY,
            read_preference=ReadPreference.PRIMARY,
        )

    async def check_topology(self):
        with timeout(10):
            hello = await self.database.client.admin.command("hello")
        if not hello.get("setName"):
            raise ValueError("OpenAgent MongoDB storage requires a replica set")

    async def transact(self, operation):
        # First-touch upserts can race on a unique index without a retry label.
        # Retry once against the committed winner so the operation can return
        # its domain conflict or replay the original receipt.
        with timeout(30):
            async with self.database.client.start_session() as session:
                for attempt in range(2):
                    try:
                        return await session.with_transaction(
                            operation,
                            read_concern=SNAPSHOT,
                            write_concern=MAJORITY,
                            read_preference=ReadPreference.PRIMARY,
                        )
                    except DuplicateKeyError:
                        if attempt:
                            raise


def stable_key(*fields) -> str:
    return sha256(canonical_json(fields).encode()).hexdigest()


def encode_cursor(*values) -> str:
    return urlsafe_b64encode(canonical_json(values).encode()).decode().rstrip("=")


def decode_cursor(value, *types):
    if value is None:
        return (None,) * len(types)
    if isinstance(value, str) and len(value) <= 16384:
        try:
            parts = json.loads(urlsafe_b64decode(value + "=" * (-len(value) % 4)))
            if (
                isinstance(parts, list)
                and len(parts) == len(types)
                and all(type(part) is expected for part, expected in zip(parts, types))
            ):
                return tuple(parts)
        except (TypeError, ValueError):
            pass
    raise ValueError("Invalid session cursor")


def now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def principal_keys(context):
    return sorted(
        {
            principal.key
            for principal in (context.authority, context.initiator, *context.audience)
        }
    )


def check_limit(value, maximum):
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError(f"Page limit must be between 1 and {maximum}")


def message_body(value):
    """Keep searchable text native and arbitrary JSON opaque to the BSON codec."""
    if isinstance(value, str):
        return {"body": value, "body_json": None}
    return {"body": None, "body_json": canonical_json(value)}
