"""Private, read-only evidence. Model text never supplies a tool, argument or path."""

from __future__ import annotations

import asyncio
import csv
import io
import json
import re
from dataclasses import dataclass
from decimal import Decimal, localcontext

from ..capabilities import procedure_reads, run_read_probe
from ..contracts import ResourceRef
from ..learning.procedure_store import digest
from .store import Conflict


@dataclass(frozen=True)
class AutomaticRead:
    """Host attestation for one zero-argument, repeatable, user-publishable read.

    The exact executor must stay registered. Its return value must be suitable
    for private tool history and model processing, as with a direct call.
    """

    source_id: str
    name: str
    executor: object
    topics: tuple[str, ...] = ()


async def _binding(room, tool):
    catalog = room.runtime.capabilities
    if not isinstance(tool, AutomaticRead) or catalog is None:
        raise PermissionError("Unbound read")
    ref = await catalog.resolve_tool_ref(tool.source_id, tool.name, room.ctx)
    await catalog.require_managed_read(ref, tool.executor, room.ctx)
    resource = ResourceRef("tool", room.ctx.tenant_id, tool.source_id + "/" + tool.name)
    for action in ("tool.call", "tool.publish"):
        # This is also a publication guard. Match Runtime policy without
        # recursively re-entering that same guard. Dispatch authorizes again.
        await room.runtime._authorize_policy(
            room.ctx, action, resource, audience=room.ctx.audience
        )
    return ref


async def resolve(room, names, expected=None, *, read=False):
    """Pin current versions, or recheck previously pinned sources without running a tool."""
    await room.require()
    bindings = getattr(room.agent.extensions, "team_reads", None) or {}
    stamps, data = [], []
    for name in names:
        rows = await room.rows("file", digest(name.casefold()))
        tool = bindings.get(name.casefold())
        if rows and tool is not None:
            raise Conflict("Ambiguous input")
        if rows:
            current = rows[0]["versions"][0]
            stamp = "file:" + current["id"]
            text = current["text"]
        elif tool is not None:
            async with asyncio.timeout(8):
                ref = await _binding(room, tool)
                stamp = "tool:" + digest(ref)
                if expected is not None and stamp != expected[len(stamps)]:
                    raise Conflict("Reader changed")
                if read:
                    with procedure_reads({(tool.source_id, tool.name)}):

                        async def invoke(reference):
                            return await room.runtime.capabilities.call_tool(
                                reference, {}, room.ctx
                            )

                        reply = await run_read_probe(invoke, ref)
                    if isinstance(reply, str):
                        text = reply
                    elif (
                        isinstance(reply, dict)
                        and not reply.get("isError")
                        and not reply.get("is_error")
                        and isinstance(reply.get("content"), list)
                        and len(reply["content"]) == 1
                        and isinstance(reply["content"][0], dict)
                        and reply["content"][0].get("type") == "text"
                    ):
                        text = reply["content"][0].get("text")
                    else:
                        raise ValueError("Invalid read result")
                    if ref != await _binding(room, tool):
                        raise Conflict("Reader changed during read")
        else:
            raise LookupError("Source unavailable")
        stamps.append(stamp)
        if read:
            if (
                not isinstance(text, str)
                or not text.strip()
                or len(text.encode()) > 32768
                or "\0" in text
            ):
                raise ValueError("Unsupported source")
            data.append(text)
    if expected is not None and stamps != expected:
        raise Conflict("Source changed")
    return stamps, data


async def validate(room, row):
    if row.get("sources"):
        await resolve(room, row["sources"], row["stamps"])


def _records(name, text):
    if name.lower().endswith(".json"):

        def unique(pairs):
            obj = dict(pairs)
            if len(obj) != len(pairs):
                raise ValueError("Duplicate column")
            return obj

        rows = json.loads(text, object_pairs_hook=unique, parse_float=str)
        if (
            not isinstance(rows, list)
            or not rows
            or not all(isinstance(r, dict) for r in rows)
        ):
            raise ValueError("Expected records")
        fields = list(rows[0])
        if any(set(row) != set(fields) for row in rows):
            raise ValueError("Inconsistent records")
    elif name.lower().endswith((".csv", ".tsv")):
        table = csv.reader(
            io.StringIO(text, newline=""),
            strict=True,
            delimiter="\t" if name.lower().endswith(".tsv") else ",",
        )
        fields = next(table, [])
        rows = [dict(zip(fields, line, strict=True)) for line in table]
    else:
        raise ValueError("Expected a table")
    if (
        not fields
        or len(fields) > 64
        or not all(fields)
        or not rows
        or len(rows) > 2000
        or len({k.casefold() for k in fields}) != len(fields)
    ):
        raise ValueError("Ambiguous table")
    return [{k.casefold(): v for k, v in row.items()} for row in rows]


def aggregate(name, text, query):
    """Exact decimal arithmetic over complete columns, with one optional equality filter."""
    try:
        rows = _records(name, text)
    except (csv.Error, RecursionError) as error:
        raise ValueError("Invalid input table") from error
    column, where, label = query["column"], query["where"], query["label"]
    if (column and column not in rows[0]) or (where and where not in rows[0]):
        raise ValueError("Missing column")
    if where:
        if any(type(r[where]) not in (int, str) for r in rows):
            raise ValueError("Missing field")
        rows = [r for r in rows if str(r[where]).casefold() == label]
    if query["operation"] == "count":
        return str(len(rows))
    values = [str(r[column]) for r in rows]
    if not values or any(
        not re.fullmatch(r"-?[0-9]{1,14}(?:\.[0-9]{1,6})?", v) for v in values
    ):
        raise ValueError("Missing or invalid amount")
    # Differences are taken between complete source totals, never within rows.
    return combine(
        "total" if query["operation"] == "gap" else query["operation"], values
    )


def combine(operation, values):
    with localcontext() as ctx:
        ctx.prec = 48
        amounts = list(map(Decimal, values))
        result = {
            "total": sum,
            "count": sum,
            "min": min,
            "max": max,
            "gap": lambda ns: abs(ns[0] - ns[1]),
        }[operation](amounts)
        return format(result.normalize(), "f")


async def unchanged(room, row):
    """Read every source again. One changed source invalidates every page of the board."""
    _, texts = await resolve(room, row["sources"], row["stamps"], read=True)
    if [digest(text) for text in texts] != row["hashes"]:
        raise Conflict("Source content changed")


async def inputs(room, row, card, *, paged=False):
    """Produce one independent branch per source. Never store raw inputs in the board."""
    from .routing import excerpt

    names = row["sources"]
    _, texts = await resolve(room, names, row["stamps"], read=True)
    hashes = [digest(text) for text in texts]
    if row.get("hashes", hashes) != hashes:
        raise Conflict("Source content changed")
    query = row["query"]
    tasks, sources, expected = [], [], []
    for i, (name, text) in enumerate(zip(names, texts)):
        if query:
            value = aggregate(name, text, query)
            expected.append(value)
            task = (
                "Report the verified "
                + ("subtotal" if query["operation"] == "gap" else query["operation"])
                + " for "
                + name
                + ". Return only the number."
            )
            source = "Checked table result for this source: " + value
        else:
            task = (
                "Using only " + name + ", list the relevant facts. "
                "Another worker will make the final decision. "
                "Overall request for context: "
                + row["title"]
                + " Your assignment is only to extract facts, preserving labels and exclusions."
            )
            source = text if paged else excerpt(text)
        tasks.append(card(i, task, [], "analyst"))
        sources.append(source)
    goal = row["title"]
    if query:
        answer = combine(query["operation"], expected)
        expected.append(answer)
        goal = {
            "total": "Add the subtotals",
            "count": "Add the counts",
            "gap": "Find the absolute difference between the two subtotals",
            "max": "Find the maximum",
            "min": "Find the minimum",
        }[query["operation"]] + ". Return only the number."
        values = expected[:-1]
        if query["operation"] in ("total", "count"):
            expression = " + ".join(values)
        elif query["operation"] == "gap":
            expression = "abs(" + " - ".join(values) + ")"
        else:
            expression = query["operation"] + "(" + ", ".join(values) + ")"
        sources.append("Calculate: " + expression)
    else:
        sources.append("\n".join(f"{n}: {t}" for n, t in zip(names, sources)))
    tasks.append(card(len(names), goal, list(range(len(names))), "synthesizer"))
    return tasks, sources, expected, hashes


def retry_calculation(query, reviewed):
    """Retry the join with the arithmetic tool over checked branch values only."""
    if not 2 <= len(reviewed) <= 4 or any(
        not re.fullmatch(r"-?[0-9]{1,24}(?:\.[0-9]{1,6})?", value) for value in reviewed
    ):
        raise ValueError("Unverified subtotal")
    result = combine(query["operation"], reviewed)
    return {
        "task": "Report the calculator result. Return only the number.",
        "data": "Calculator result: " + result,
        "previous": [],
        "feedback": "",
    }
