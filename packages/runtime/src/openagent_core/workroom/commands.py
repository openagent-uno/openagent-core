"""Public workroom boundary. Never derive identity or a model selector from client JSON."""

from . import briefing, files, methods, plans


async def execute(room, body):
    if not isinstance(body, dict) or not isinstance(body.get("op"), str):
        raise ValueError("Invalid request")  # noqa: TRY004 - malformed wire data
    op = body["op"]
    args = {k: v for k, v in body.items() if k != "op"}
    fields = set(args)
    if "revision" in fields and type(args["revision"]) is not str:
        raise ValueError("Invalid revision")
    if op == "preview" and fields == {"key", "revision", "version"}:
        return await files.preview(room, **args)
    if op == "propose" and fields == {"title", "steps", "revision"}:
        await methods.propose(
            room, args["title"], args["steps"], expected=args["revision"]
        )
    elif op == "distill" and fields == {"title", "example", "revision"}:
        await plans.distill(room, **args)
    elif (
        op == "method"
        and fields == {"key", "revision", "action"}
        and type(args["action"]) is str
    ):
        await methods.decide(room, **args)
    elif op == "automation" and fields == {"enabled", "revision"}:
        from .routing import configure

        await configure(room, args["enabled"], args["revision"])
    elif op == "coordinate" and fields == {"goal", "context", "budget"}:
        from .teams import start

        await start(room, **args)
    elif (
        op == "team"
        and fields == {"key", "revision", "action"}
        and type(args["action"]) is str
    ):
        from .teams import decide

        await decide(room, **args)
    elif op == "plan" and fields == {"key", "revision", "context", "budget"}:
        await plans.create(room, **args)
    elif op == "advance" and fields == {"key", "revision"}:
        await plans.advance(room, **args)
    elif op == "finish" and fields == {"key", "revision", "action"}:
        await plans.finish(room, **args)
    elif op == "save" and fields == {"name", "text", "revision"}:
        await files.save(room, **args)
    elif op == "file" and fields == {"key", "revision", "action", "version"}:
        await files.edit(room, **args)
    elif op == "remind" and fields == {"label", "due", "repeat"}:
        await briefing.remind(room, **args)
    elif (
        op == "complete"
        and fields == {"key", "revision", "remove"}
        and type(args["remove"]) is bool
    ):
        await briefing.complete(room, **args)
    elif op == "seen" and fields == {"tokens"}:
        await briefing.acknowledge(room, **args)
    else:
        raise ValueError("Invalid operation")
    return await briefing.snapshot(room)
