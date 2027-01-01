"""Private analysis teams. Runtime owns all parent and child execution lifetimes."""

from __future__ import annotations

import asyncio
import json
import re
import time
from dataclasses import replace
from uuid import uuid4

from ..contracts import ResourceRef, RunRequest
from . import bounds, claims, documents, evidence, pages, plans
from .methods import clean, requires_number
from .store import Conflict, Workroom

PARENT = "private-team-v1-"
CHILD = "private-member-v1-"
ACTIVE = {"planning", "running"}
LEASE = 150
MAX_TASKS = 8


_LAUNCH = re.compile(
    r"(?i)^(avvia (?:un )?team|coordina (?:un )?team|start (?:a )?team)"
    r"(?: \((\d{1,2})\))?:[ \t]*([^\n]+)(?:\n+([\s\S]+))?$"
)


async def launch_from_chat(room, request):
    """Only a direct, explicit user request can allocate a new team."""
    if request.attachments or request.steer_run_id:
        return None
    match = _LAUNCH.fullmatch(request.input.strip())
    if not match:
        return None
    command, cap, goal, source = match.groups()
    budget = int(cap or 17)
    italian = not command.casefold().startswith("start")
    try:
        row = await start(room, goal, source or goal, budget)
    except (ValueError, PermissionError, LookupError, RuntimeError):
        return (
            "Avvio non confermato. Controlla la bacheca, i permessi e il limite di chiamate."
            if italian
            else "Launch unconfirmed. Check the board, permissions and call limit."
        )
    from ..runtime import guard_current_publication

    async def live():
        await room.one("team", row["id"])

    guard_current_publication(live)
    return (
        f"Team avviato. Massimo {budget} chiamate al modello. Segui i lavori in Memoria → Teams."
        if italian
        else f"Team started. Up to {budget} model calls. Track progress in Memory → Teams."
    )


def public(row, now):
    item = {
        k: v
        for k, v in row.items()
        if k
        not in {
            "expires",
            "session",
            "hashes",
            "stamps",
            "query",
            "document_version",
            "flexible",
        }
    }
    if row["state"] in ACTIVE and row["expires"] <= now:
        item["state"] = "interrupted"
    return item


def _card(i, task, needs, role):
    return {
        "index": i,
        "instruction": task,
        "needs": needs,
        "role": role,
        "state": "waiting",
        "answer": "",
        "feedback": "",
        "attempts": [],
    }


def _task_text(text, limit):
    # A question is valid for one-off analysis, never learned as a preference.
    if isinstance(text, str) and text.rstrip().endswith("?"):
        return clean(text.rstrip()[:-1], limit - 1) + "?"
    return clean(text, limit)


def _compile(raw, goal, budget):
    """Require a bounded acyclic graph. The host owns the final join and its goal."""
    if len(raw) > 5000:
        raise ValueError("Plan too large")
    if raw.startswith("\x60\x60\x60json\n") and raw.endswith("\x60\x60\x60"):
        raw = raw[8:-3].strip()
    rows = json.loads(raw)
    if (
        not isinstance(rows, list)
        or not 2 <= len(rows) <= MAX_TASKS
        or 2 * (len(rows) + 1) > budget
    ):
        raise ValueError("Invalid graph size")
    if all(isinstance(item, str) for item in rows):
        rows = [{"task": item, "needs": []} for item in rows]
    tasks = []
    seen = set()
    for i, row in enumerate(rows):
        if not isinstance(row, dict) or set(row) != {"task", "needs"}:
            raise ValueError("Invalid task")
        deps = row["needs"]
        if (
            not isinstance(deps, list)
            or any(type(d) is not int or not 0 <= d < i for d in deps)
            or len(set(deps)) != len(deps)
        ):
            raise ValueError("Invalid dependency")
        task = _task_text(row["task"], 240)
        if task.casefold() in seen:
            raise ValueError("Repeated instruction")
        seen.add(task.casefold())
        if re.fullmatch(r"question [a-z]", task, re.IGNORECASE):
            raise ValueError("Empty planner template")
        if (
            requires_number(goal)
            and re.search(
                r"(?i)^(?:what is the (?:total |average )?(?:number|count|quantity|amount)|how many|quanti|quante|qual [èe] (?:il numero|la quantità))",
                task,
            )
            and not requires_number(task)
        ):
            task += " Return just the number."
        tasks.append(_card(i, task, deps, "analyst" if not deps else "specialist"))
    if sum(not task["needs"] for task in tasks) < 2:
        raise ValueError("Need independent perspectives")
    tasks.append(_card(len(tasks), goal, list(range(len(tasks))), "synthesizer"))
    return tasks


def _fallback(goal):
    # A bad proposal is never interpreted as an instruction or an authorization.
    if requires_number(goal):
        return [
            _card(0, goal, [], "analyst"),
            _card(1, goal, [], "specialist"),
            _card(2, goal, [0, 1], "synthesizer"),
        ]
    return [
        _card(
            0,
            "Extract only the relevant facts and constraints for this goal. " + goal,
            [],
            "analyst",
        ),
        _card(
            1,
            "Solve the goal independently, checking for missing information. " + goal,
            [],
            "specialist",
        ),
        _card(2, goal, [0, 1], "synthesizer"),
    ]


async def _check(room, row):
    await room.require(write=True, learning=True)
    latest = await room.one("team", row["id"])
    if (
        latest["owner"] != row["owner"]
        or latest["state"] not in ACTIVE
        or latest["expires"] <= time.time()
        or latest["session"] != room.ctx.session_id
    ):
        raise Conflict("Team stopped")
    await room.runtime.authorize(
        room.ctx,
        "run.delegate",
        ResourceRef("session", room.ctx.tenant_id, room.ctx.session_id),
        audience=room.ctx.audience,
    )


async def _dispatch(room, key, revision, initial=None):
    """Take a fresh ownership token before submitting. Never replay a previous attempt."""
    await plans.preflight(room)
    await room.runtime.authorize(
        room.ctx,
        "run.delegate",
        ResourceRef("session", room.ctx.tenant_id, room.ctx.session_id),
        audience=room.ctx.audience,
    )
    inline = initial is not None and initial.get("automatic") is True
    if inline:
        # A second top-level run in this session waits for the current turn.
        # Use the admitted turn itself as coordinator and cancellation owner.
        from ..runtime import current_execution_context, current_run_id

        owner = current_run_id()
        if not owner or current_execution_context() != room.ctx:
            raise PermissionError("Automatic work requires the original chat run")
    else:
        owner = PARENT + uuid4().hex

    def claim(row):
        if initial is None:
            if row["session"] != room.ctx.session_id or public(row, time.time())[
                "state"
            ] not in {"paused", "blocked", "interrupted"}:
                raise Conflict("Cannot resume this team")
            for task in row["tasks"]:
                if task["state"] != "checked":
                    task["state"] = "waiting"
                    task["round"] = 0
            remaining = sum(t["state"] != "checked" for t in row["tasks"])
            if row["budget"] - row["spent"] < (2 * remaining if row["tasks"] else 7):
                raise Conflict("Insufficient budget to finish")
        else:
            row = initial
        row.update(
            owner=owner,
            state="running" if row["tasks"] else "planning",
            expires=int(time.time()) + LEASE,
        )
        return row

    row = await room.change("team", key, revision, claim, learning=True, from_chat=True)
    if inline:
        try:
            return await _coordinate(room, row)
        finally:
            await _stop_if_owned(room, row)
    try:
        # Only an opaque reference enters the general run history.
        receipt = await room.runtime.submit(
            RunRequest(
                owner,
                room.ctx.session_id,
                owner,
                "Private team " + key,
                deadline_seconds=900,
            ),
            room.ctx,
        )
        if receipt.run_id != owner or (
            receipt.terminal and receipt.status != "success"
        ):
            raise Conflict("Unable to start team")
    except Exception:
        await _stop_if_owned(room, row)
        raise
    return row


async def start(room, goal, context, budget, *, routing=None):
    if (
        type(budget) is not int
        or not 7 <= budget <= 49
        or not isinstance(context, str)
        or not 1 <= len(context.strip()) <= 4000
        or "\0" in context
    ):
        raise ValueError("Invalid team request")
    goal = _task_text(goal, 360)
    return await _dispatch(
        room,
        uuid4().hex,
        "",
        {
            "title": goal,
            "session": room.ctx.session_id,
            "context": context.strip(),
            "tasks": [],
            "budget": budget,
            "spent": 0,
            "strategy": "automatic",
            **(routing or {}),
        },
    )


async def decide(room, key, revision, action):
    row = await room.one("team", key, revision)
    if action in ("resume", "accept"):
        await evidence.validate(room, row)
    if action == "resume":
        return await _dispatch(room, key, revision)
    if action == "accept" and row["state"] == "review":
        return await room.change(
            "team", key, revision, lambda r: dict(r, state="accepted"), learning=True
        )
    if action == "forget" and public(row, time.time())["state"] not in ACTIVE:
        return await room.change("team", key, revision, lambda _: None)
    if (
        action != "pause"
        or row["state"] not in ACTIVE
        or row["session"] != room.ctx.session_id
    ):
        raise Conflict("Unavailable action")
    changed = await room.change("team", key, revision, _paused)
    try:
        await room.runtime.cancel(row["owner"], room.ctx)
    except LookupError:
        # A concurrent submission still observes the persisted stop fence.
        pass
    return changed


def _paused(row):
    for task in row["tasks"]:
        if task["state"] in {"working", "reviewing"}:
            task["state"] = "waiting"
    return dict(row, state="paused", expires=0)


async def _stop_if_owned(room, row):
    try:
        current = await room.one("team", row["id"])
        if current["owner"] == row["owner"] and current["state"] in ACTIVE:
            await room.change("team", row["id"], current["revision"], _paused)
    except (Conflict, PermissionError, LookupError):
        # A lost grant cannot be used even to clean up. Lease expiry exposes recovery.
        return


async def _member(room, row, run, role, data):
    """One native child session, no tools. Only verified private state receives text."""
    request = RunRequest(
        run, CHILD + uuid4().hex, run, "Private analysis " + role, deadline_seconds=65
    )
    response = []

    async def perform(child):
        await _check(room, row)
        await evidence.validate(room, row)
        model = await plans.preflight(room)
        route = getattr(model, "model", None) or "default"
        resource = ResourceRef("model", child.tenant_id, route)
        await room.runtime.authorize(
            child, "model.use", resource, audience=child.audience
        )
        answer = await plans.infer(room, role, data, authorized_model=(model, route))
        if (getattr(model, "model", None) or "default") != route:
            raise PermissionError("Changed child model route")
        await room.runtime.authorize(
            child, "model.use", resource, audience=child.audience
        )
        await _check(room, row)
        response.append(answer)

    registrations = room.runtime.services.executor._team_workers
    registrations[run] = request, row["owner"], perform
    try:
        child = await room.runtime.spawn(request, room.ctx)
        if (
            child.status != "success"
            or child.parent_run_id != row["owner"]
            or child.run_id != run
            or len(response) != 1
        ):
            raise ValueError("No verified child result")
        return response[0]
    finally:
        registrations.pop(run, None)


async def execute(executor, request, ctx, runtime):
    """Deny unregistered, expired, cross-session and replayed internal requests."""
    if request.run_id.startswith(CHILD):
        registered = executor._team_workers.get(request.run_id)
        if (
            not registered
            or registered[0] != request
            or registered[1] != ctx.parent_run_id
        ):
            raise PermissionError("Unregistered member")
        await registered[2](ctx)
        return "Private analysis complete"
    room = Workroom(executor.agent, runtime, ctx)
    key = request.input.removeprefix("Private team ")
    if not re.fullmatch("[0-9a-f]{32}", key) or request.input != "Private team " + key:
        raise PermissionError("Unknown board")
    row = await room.one("team", key)
    if (
        row["owner"] != request.run_id
        or row["session"] != ctx.session_id
        or request.idempotency_key != request.run_id
    ):
        raise PermissionError("Not the current coordinator")
    await _check(room, row)
    try:
        result = await _coordinate(room, row)
        return "Private team " + result["state"]
    finally:
        await _stop_if_owned(room, row)


async def _save(room, row, **changes):
    await _check(room, row)
    return await room.change(
        "team",
        row["id"],
        row["revision"],
        lambda r: dict(r, expires=int(time.time()) + LEASE, **changes),
        learning=True,
    )


async def _coordinate(room, row):
    bound = bounds.check(row["title"], row["context"])
    source = bound.annotate(row["context"]) if bound else row["context"]
    inputs, expected = [], []
    decision = None
    if row.get("sources"):
        readable = (
            not row["query"]
            and not requires_number(row["title"])
            and (not row["tasks"] or row.get("document_version") in (1, 2))
        )
        generated, inputs, expected, hashes = await evidence.inputs(
            room, row, _card, paged=readable
        )
        if readable:
            decision = documents.prepare(row["title"], row["sources"], inputs[:-1])
            if not decision and any(map(pages.is_long, inputs[:-1])):
                raise pages.TooLarge("Unsupported document")
            if decision and decision.paged:
                count = len(decision.pages)
                final = _card(
                    count, row["title"], list(range(count)), "synthesizer"
                )
                generated = [_card(i, "", [], "analyst") for i in range(count)]
                generated.append(final)
                inputs = [""] * len(generated)
            if decision:
                for branch, page in zip(generated[:-1], decision.pages, strict=True):
                    branch["instruction"] = "Find relevant passages in " + (
                        decision.label(page)
                    )
                    if page.total == 1 and page.stop == 1:
                        # One possible position. Never spend two calls copying its index.
                        branch.update(
                            state="checked", answer="1", verification="single-passage"
                        )
        if row["tasks"] and len(row["tasks"]) != len(generated):
            raise Conflict("Reading plan changed")
        if not row["tasks"]:
            budget = row["budget"]
            if decision and decision.paged:
                # A page cannot be skipped. Raise only a default limit, never one
                # that the host or the user chose.
                if row.get("flexible"):
                    budget = max(budget, pages.calls(len(decision.pages)))
                if budget < 2 * len(generated):
                    raise pages.TooLarge("Allow more model calls")
            row = await _save(
                room,
                row,
                tasks=generated,
                state="running",
                strategy="sources",
                budget=budget,
                **(
                    {"document_version": 2 if decision.paged else 1}
                    if decision
                    else {}
                ),
                hashes=hashes,
            )
    if not row["tasks"] and bound:
        # The source supplies a fixed comparison, so no generative plan is needed.
        # Avoid letting a speculative plan reinterpret a hard requirement.
        tasks = _fallback(row["title"])
        tasks[0]["instruction"] = (
            "Check numerical limits, then all other requirements. " + row["title"]
        )
        tasks[1]["instruction"] = (
            "Check exclusions and missing features, then verify the quantities. "
            + row["title"]
        )
        row = await _save(
            room, row, tasks=tasks, state="running", strategy="independent"
        )
    if not row["tasks"]:
        row = await _save(room, row, spent=row["spent"] + 1)
        try:
            proposal = await plans.infer(
                room,
                "questions" if requires_number(row["title"]) else "planner",
                {"task": row["title"], "data": row["context"]},
            )
            tasks = _compile(proposal, row["title"], row["budget"] - row["spent"])
            strategy = "planned"
        except (ValueError, RecursionError, TimeoutError):
            tasks = _fallback(row["title"])
            strategy = "independent"
        row = await _save(room, row, tasks=tasks, state="running", strategy=strategy)

    tasks = row["tasks"]
    # A single final document task can retry. Never persist rejected
    # candidates across claims, revisions, sessions or a resumed board.
    previous = ()
    problems, supported = (), None
    pending = {}
    try:
        while True:
            # Completed dependencies unlock their own successors immediately.
            ready = [
                t
                for t in tasks
                if t["state"] in {"waiting", "retry"}
                and all(tasks[i]["state"] == "checked" for i in t["needs"])
            ]
            ready.sort(key=lambda t: (len(t["attempts"]), t["index"]))
            free = min(plans.WIDTH - len(pending), (row["budget"] - row["spent"]) // 2)
            launch = ready[:free]
            for t in launch:
                role = "specialist" if t["attempts"] else t["role"]
                t.update(state="working", round=t.get("round", 0) + 1)
                t["attempts"].append(
                    {
                        "worker": CHILD + uuid4().hex,
                        "role": role,
                        "reviewer": CHILD + uuid4().hex,
                    }
                )
            if launch:
                row = await _save(
                    room, row, tasks=tasks, spent=row["spent"] + 2 * len(launch)
                )
                for t in launch:
                    attempt = t["attempts"][-1]
                    data = {
                        "task": t["instruction"],
                        "data": inputs[t["index"]] if inputs else source,
                        "previous": []
                        if expected
                        else [tasks[i]["answer"] for i in t["needs"]],
                        "feedback": t["feedback"],
                    }
                    if expected and t["needs"] and len(t["attempts"]) > 1:
                        data = evidence.retry_calculation(
                            row["query"], [tasks[i]["answer"] for i in t["needs"]]
                        )
                        attempt["tool"] = "calculator"
                    if decision:
                        data["document"] = decision.request(
                            t["index"], tasks, len(t["attempts"]) > 1, problems
                        )
                    elif inputs and not expected:
                        data["source_review"] = True
                    work = data
                    if (
                        bound
                        and bound.names
                        and bound.remaining
                        and t["feedback"].startswith("Option check failed:")
                    ):
                        # Do not anchor the replacement on the rejected label.
                        # The reviewer below still sees every original alternative.
                        work = dict(
                            data,
                            task=row["title"],
                            data=bound.remaining,
                            feedback="Check every requirement against the remaining options.",
                        )
                    job = asyncio.create_task(
                        _member(room, row, attempt["worker"], attempt["role"], work)
                    )
                    pending[job] = (t, data, None)

            if not pending:
                state = (
                    "review"
                    if all(t["state"] == "checked" for t in tasks)
                    else (
                        "exhausted" if row["budget"] - row["spent"] < 2 else "blocked"
                    )
                )
                if decision and decision.paged and state == "review":
                    await evidence.unchanged(room, row)
                await evidence.validate(room, row)
                return await _save(room, row, tasks=tasks, state=state)
            done, _ = await asyncio.wait(
                pending, return_when=asyncio.FIRST_COMPLETED, timeout=90
            )
            if not done:
                raise TimeoutError("Worker timeout")
            for job in done:
                task, data, answer = pending.pop(job)
                try:
                    value = job.result()
                    # A page reader's reply is reduced to passage numbers. A long
                    # explanation around them is ignored, never stored.
                    if len(value) > 1400 and not (
                        decision and task["index"] < len(decision.pages)
                    ):
                        raise ValueError("Overlong result")
                    numeric = not decision and requires_number(task["instruction"])
                    if answer is None:
                        if decision and (done_page := decision.settled(task["index"], value)):
                            # The reserved call of the second reader is free again.
                            task["attempts"][-1]["reviewer"] = ""
                            row["spent"] -= 1
                            answer, task["verification"] = done_page
                            task.update(state="checked", answer=answer, feedback="")
                            continue
                        task["state"] = "reviewing"
                        request = dict(data, feedback="")
                        if not numeric and (
                            not decision or (task["needs"] and not decision.field)
                        ):
                            request["candidate"] = value
                        reviewer = task["attempts"][-1]["reviewer"]
                        check = asyncio.create_task(
                            _member(
                                room,
                                row,
                                reviewer,
                                "recalculate" if numeric else "reviewer",
                                request,
                            )
                        )
                        pending[check] = (
                            task,
                            data,
                            plans.numeric_delivery(value) if numeric else value,
                        )
                        continue
                    passed = (
                        plans.confirms(answer, value) if numeric else value == "PASS"
                    )
                    excluded = bound.conflict(answer) if bound else None
                    if decision:
                        result = decision.reconcile(
                            task["index"],
                            answer,
                            value,
                            computed=data["document"].get("computed"),
                            previous=previous,
                        )
                        if (
                            not result and task["needs"] and not decision.field
                        ):
                            verdict = decision.verify(data["document"], answer, value)
                            proof = "documents+claims"
                            if not verdict.problems and row["spent"] < row["budget"]:
                                # True sentences can still end in a wrong or
                                # contradictory conclusion.
                                final = CHILD + uuid4().hex
                                task["attempts"][-1]["conclusion"] = final
                                row = await _save(
                                    room, row, tasks=tasks, spent=row["spent"] + 1
                                )
                                reply = await _member(
                                    room,
                                    row,
                                    final,
                                    "reviewer",
                                    {
                                        "document": {
                                            **data["document"],
                                            "conclusion": True,
                                        },
                                        "candidate": answer,
                                    },
                                )
                                proof += "+conclusion"
                                if not claims.concluded(reply):
                                    verdict = replace(
                                        verdict, problems=(claims.WRONG_CONCLUSION,)
                                    )
                            if not verdict.problems:
                                supported = (
                                    answer,
                                    decision.support(data["document"], verdict),
                                    proof,
                                )
                            # Wrong length alone never hides a supported answer. A
                            # failed rewrite cannot discard the supported draft.
                            if supported and (
                                not (verdict.problems or verdict.style)
                                or task["round"] >= 2
                            ):
                                result = supported[0], supported[2]
                                task["support"] = supported[1]
                            problems = verdict.problems + verdict.style
                        if (
                            not result
                            and task["needs"]
                            and decision.field
                            and not decision.check
                        ):
                            previous = (
                                decision.resolve(answer),
                                decision.resolve(value),
                            )
                        if data["document"].get("computed"):
                            task["attempts"][-1]["tool"] = "document-check"
                        passed = result is not None
                        if result:
                            answer, task["verification"] = result
                    elif expected:
                        checked = expected[task["index"]]
                        if not plans.confirms(checked, answer):
                            # Only a complete, exact table operation and a matching
                            # blind recalculation may replace a faulty model answer.
                            if plans.confirms(checked, value):
                                task["verification"] = "table+reviewer"
                                answer, passed = checked, True
                            else:
                                excluded = "The independent table check disagrees"
                        elif passed:
                            task["verification"] = "table+both"
                            answer = checked
                    if passed and not excluded:
                        task.update(state="checked", answer=answer, feedback="")
                        continue
                    if decision:
                        reason = (
                            "Some claims have no matching passage."
                            if task["needs"] and not decision.field
                            else "Source references or independent answers could not be verified."
                        )
                    elif expected:
                        reason = "Recalculate from checked values. Return one number."
                    elif excluded:
                        reason = (
                            f"Option check failed: {excluded}. Check the other options."
                        )
                    else:
                        reason = (
                            "Recalculate independently." if numeric else value[:240]
                        )
                except (ValueError, TimeoutError):
                    reason = "Worker unavailable or invalid response."
                    if supported and task["round"] >= 2 and task is tasks[-1]:
                        task.update(
                            state="checked",
                            answer=supported[0],
                            verification=supported[2],
                            support=supported[1],
                            feedback="",
                        )
                        continue
                task.update(
                    state="retry" if task["round"] < 2 else "blocked", feedback=reason
                )
            row = await _save(room, row, tasks=tasks, spent=row["spent"])
    finally:
        for job in pending:
            job.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
