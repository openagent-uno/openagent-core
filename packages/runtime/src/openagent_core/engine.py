"""Supported adapter for the existing agent algorithm and module dispatcher.

Importing Agent requests the optional engine dependencies. Hosts construct the
agent with explicitly selected model, storage and pool; Runtime owns admission,
authorization, cancellation and durable execution identity.
"""
from __future__ import annotations
from typing import Any
from .contracts import ExecutionContext, RunRequest, ResourceRef, ModelCatalog, require_authorized
from .runtime import Runtime, check_current_publication, current_execution_context, current_runtime, has_current_publication_guard
from .dream_evidence import is_document_dream
from .persistence import closing_stream


def __getattr__(name: str):
    if name == 'Agent':
        from .core.agent import Agent
        return Agent
    if name == 'MemoryDB':
        from .memory.db import MemoryDB
        return MemoryDB
    if name == "ModelDispatcher":
        from .models.dispatcher import ModelDispatcher
        return ModelDispatcher
    if name == "FfmpegVideoFrameExtractor":
        from .models.video_frames import FfmpegVideoFrameExtractor
        return FfmpegVideoFrameExtractor
    if name == "NativeProvider":
        from .models.native_provider import NativeProvider
        return NativeProvider
    if name == 'MCPPool':
        from .mcp.pool import MCPPool
        return MCPPool
    if name == 'PoolCapabilitySource':
        from .mcp.catalog import PoolCapabilitySource
        return PoolCapabilitySource
    raise AttributeError(name)


class AgentExecutor:
    def __init__(self, agent: Any, *, owns_agent: bool = True, request_scope=None,
                 command_handler=None, require_final_answer: bool = False,
                 operations=(), resolve_operation=None, operation_inference=None) -> None:
        from .operations import StagedOperation
        definitions = tuple(operations)
        if any(not isinstance(value, StagedOperation) for value in definitions):
            raise TypeError('Expected versioned staged operation definitions')
        self._operations = {value.name: value for value in definitions}
        if len(self._operations) != len(definitions) or bool(definitions) != callable(resolve_operation):
            raise ValueError('Operation names must be unique and have a host selector')
        self._resolve_operation = resolve_operation
        self._operation_inference = operation_inference
        self.agent = agent
        self.owns_agent = owns_agent
        self.request_scope = request_scope
        self.command_handler = command_handler
        from .learning.preferences import RecentAnswers
        self._recent_answers = RecentAnswers()
        self._team_workers = {}
        self.require_final_answer = require_final_answer

    async def start(self, runtime: Runtime) -> None:
        from .core.hooks import set_hooks, set_quick_commands
        set_hooks(self.agent.config.get("hooks", {}))
        set_quick_commands(self.agent.config.get("quick_commands", {}))
        try:
            await self.agent.initialize()
            bind = getattr(self.agent.capability_pool, "bind_capability_catalog", None)
            if callable(bind):
                bind(runtime.capabilities, trusted_modules=runtime.enabled_module_ids,
                     user_sources=runtime.service("user_sources", frozenset()))
        except BaseException:
            if self.owns_agent:
                await self.agent.shutdown()
            raise

    async def close(self) -> None:
        if self.owns_agent:
            await self.agent.shutdown()

    async def execute_chat_command(self, request: RunRequest, context: ExecutionContext,
                                   runtime: Runtime, *, host: Any = None) -> Any:
        """Interpret single-line slash input through the shared command service.

        For an admitted run, host actions are unavailable by default: a run
        cannot safely stop itself or rotate a selector owned by another process.
        Interactive hosts call Runtime.chat_command beside runs for those actions.
        Supply only domain authorization/session ports, never a command catalogue.
        Return None for ordinary text, including multiline slash-prefixed input.
        """
        from .chat_commands import (ChatCommandRequest, ChatCommandService,
                                    DeferredChatCommandHost, SessionRef, SESSION_SCOPE)
        text = request.input
        if not text.startswith('/') or '\n' in text:
            return None
        name, _, argument = text.strip().partition(' ')
        await require_authorized(runtime.services.authorizer, context, 'run.publish',
            ResourceRef('session', context.tenant_id, context.session_id), audience=context.audience)
        port = host if host is not None else DeferredChatCommandHost(can_apply=False)
        result = await ChatCommandService(self.agent, port, scopes={SESSION_SCOPE}).execute(
            ChatCommandRequest(name[1:].lower(), SessionRef(context.session_id), argument.strip() or None))
        return result

    async def execute(self, request: RunRequest, context: ExecutionContext, runtime: Runtime) -> str:
        if request.run_id.startswith(("private-team-v1-", "private-member-v1-")):
            from .workroom.teams import execute
            return await execute(self, request, context, runtime)
        if self.command_handler is not None:
            handled = await self.command_handler(request, context, runtime)
            if handled is not None:
                return handled
        if self.request_scope is not None:
            async with self.request_scope(request, context, runtime) as resolved:
                return await self._execute_selected(request, resolved, context, runtime)
        return await self._execute_selected(request, request, context, runtime)

    async def _execute_selected(self, request, resolved, context, runtime):
        if self._resolve_operation is not None:
            from .operations import resolve_operation, run_operation
            invocation = await resolve_operation(self._resolve_operation, request, context)
            if invocation is not None:
                operation = self._operations.get(invocation.name)
                if operation is None:
                    raise ValueError('The host selected an unknown operation')
                return await run_operation(runtime, request, context, operation, invocation,
                                           self._resolve_operation, self._operation_inference)
        from .learning.preferences import bind, prepare
        defaults = await prepare(self.agent, request, context, runtime, self._recent_answers)
        if isinstance(defaults, str):
            return defaults
        from .capabilities import procedure_reads
        from .learning.procedures import permitted_reads
        with bind(context, request.run_id, defaults), procedure_reads(permitted_reads(self.agent, defaults)):
            return await self._execute_agent(resolved, context, runtime)


    async def _execute_agent(self, request, context, runtime):
        from .artifacts import native_output_scope
        from .run_models import run_model_scope
        with native_output_scope(request.run_id):
            async with run_model_scope(getattr(self.agent, "model", None), request, context, runtime):
                result = await self._execute(request, context, runtime)
        # Text-only executor subclasses can still return a string.
        text, delivered_file = (result, False) if isinstance(result, str) else result
        if self.require_final_answer and not (text.strip() or delivered_file):
            raise RuntimeError("The agent did not produce a final answer.")
        return text


    async def _execute(self, request: RunRequest, context: ExecutionContext, runtime: Runtime) -> tuple[str, bool]:
        from .core.agent import clear_run_failure, take_run_failure
        clear_run_failure()
        model = None
        if request.model_ref is not None:
            models = runtime.service(ModelCatalog)
            if models is None:
                raise ValueError("A model override requires a host-supplied ModelCatalog adapter")
            model = await models.resolve(request.model_ref, context)
        chunks = []
        from .result_attribution import (
            RESULT_ATTRIBUTION_EVENT, RESULT_ATTRIBUTIONS_FIELD, attribution_metadata, attribution_suffix,
            run_result_attributions,
        )
        from .stream.content_parts import ContentMarkerStreamFilter
        marker_filter = ContentMarkerStreamFilter()
        structured = getattr(getattr(runtime, "settings", None), "structured_result_attributions", False) is True
        async def can_publish() -> None:
            await check_current_publication()
            await require_authorized(runtime.services.authorizer, context, "run.publish",
                ResourceRef("session",context.tenant_id,context.session_id),audience=context.audience)
        project = None
        if getattr(getattr(self.agent, "extensions", None), "personal_workroom", False):
            from .workroom.delivery import projection
            project = projection(self.agent, context, request)

        def final_only() -> bool:
            return project is not None or (is_document_dream(context) and has_current_publication_guard())
        async def status(text: str) -> None:
            if final_only():
                return
            await can_publish()
            await runtime.services.store.append_event(request.run_id,"run.status",{"text":text})
        final_text = None
        final_answer = None
        from .mcp_apps import application_context_scope
        lookup = getattr(runtime, "service", None)
        apps = lookup("mcp_apps") if callable(lookup) else None
        read_context = getattr(apps, "prompt_context", None)
        application_context = await read_context(context) if callable(read_context) else {}
        from .deliveries import delivered_message_scope
        from .contracts import SessionRef
        delivery_reader = getattr(runtime.services.store, "delivery_context", None)
        delivered = ()
        if callable(delivery_reader):
            reference = SessionRef(authority=context.authority.authority, tenant_id=context.tenant_id,
                                   agent_id=context.agent_id, session_id=context.session_id)
            delivered = await delivery_reader(reference, context, limit=20, max_bytes=65_536)
        message = request.input
        if getattr(request, "steer_run_id", None) is not None:
            from .steering import continuation_input
            message = continuation_input(await runtime.steering_inputs(request, context), message)
        with application_context_scope(application_context), delivered_message_scope(delivered):
            async with closing_stream(self.agent.run_stream(message,session_id=request.session_id,
                    attachments=list(request.attachments),on_status=status,model_override=model,
                    author={"kind":context.author.kind,"handle":context.author.key})) as events:
                async for event in events:
                    if RESULT_ATTRIBUTIONS_FIELD in event:
                        event = dict(event)
                        event.pop(RESULT_ATTRIBUTIONS_FIELD)
                    kind = event.get("kind")
                    if final_only() and kind not in {"done", "error"}:
                        # Publish only the authorized, checked conclusion.
                        # Keep the normal fallback for models that only emit deltas.
                        if kind == "delta":
                            chunks.append(event.get("text") or "")
                        continue
                    await can_publish()
                    if kind == "done" and event.get("errored"):
                        # Agent.run_stream reports provider failures as a terminal
                        # frame so channel clients can display them. A durable run
                        # must fail instead of recording that frame as an answer.
                        from .core.public_errors import RunTurnError, RunErrorClass
                        failure = RunErrorClass(event.get("error_code"))
                        raise RunTurnError(failure.public_message, code=failure.code)
                    if kind == "delta":
                        chunks.append(event.get("text") or "")
                        event = {**event, "text": marker_filter.feed(event.get("text") or "")}
                    elif kind == "done":
                        credit_text = None
                        final_text = event.get("text") or ""
                        if project is not None:
                            final_text = project(final_text or "".join(chunks))
                            event = {"kind": "done", "text": final_text, "final_answer": {"text": final_text}}
                        attachment_bindings = []
                        from .stream.content_parts import parse_response_content
                        from .responses import ResponsePolicy
                        from .core.execution_origin import current_ingress_identity
                        ingress = current_ingress_identity()
                        turn = getattr(ingress, "turn_context", None)
                        policy = ResponsePolicy.for_turn(context, turn)
                        parsed = parse_response_content(final_text, allow_inline_ui=policy.permits("ui_view"),
                                                        allow_blocks=True, policy=policy)
                        if is_document_dream(context):
                            from .stream.final_answer import canonical_final_answer
                            attributions = await run_result_attributions(runtime, context, request.run_id)
                            if attributions:
                                await can_publish()
                            # Maintenance produces a report. A model-authored media
                            # marker cannot publish a file into another surface.
                            final_text = parsed.text
                            attested = event.get("final_answer")
                            final_answer = canonical_final_answer(
                                attested["text"], attributions=attributions, structured_result_attributions=structured,
                            ) if (
                                isinstance(attested, dict) and isinstance(attested.get("text"), str)
                            ) else None
                            canonical = canonical_final_answer(
                                final_text, attributions=attributions, structured_result_attributions=structured,
                            )
                            if attributions:
                                final_text = canonical["text"]
                            await runtime.services.store.append_event(request.run_id, "run.stream", {
                                "kind": "done", "content_format": "openagent.canonical-content/v1",
                                **canonical, "final_answer": final_answer,
                            })
                            continue
                        verified_views = []
                        if parsed.attachments or parsed.ui_refs or parsed.text != final_text.strip() or any(
                                part["kind"] == "ui_block" for part in parsed.parts):
                            from .artifacts import (
                                SESSION_ARTIFACT_PREFIX, canonical_artifact_id, document_turn_originals,
                                _resolve_document_output,
                                is_native_output, session_output_reference,
                            )
                            from .memory.document_exposure import has_document_exposure
                            from .memory.vault.privacy import (
                                require_unprotected_connector_execution, require_unprotected_execution,
                            )
                            db = getattr(self.agent, "memory_db", None)
                            parts, attachments = [], []
                            unavailable = set()
                            for part in parsed.parts:
                                if part["kind"] == "ui_view":
                                    validator = getattr(getattr(self.agent, "extensions", None), "content_validator", None)
                                    if validator and turn:
                                        view = await validator(part=part, session_id=request.session_id,
                                            principal=turn.on_behalf_identity, db=db, ingress=ingress)
                                        if view is not None:
                                            verified_views.append(dict(view))
                                            parts.append(dict(view))
                                    continue
                                if part["kind"] != "attachment":
                                    parts.append(part)
                                    continue
                                value = part["attachment"]
                                if not policy.permits(value["type"]):
                                    continue
                                marker = (value["type"], value["path"])
                                artifact_marker = value["path"].startswith(SESSION_ARTIFACT_PREFIX)
                                original = None
                                try:
                                    if artifact_marker:
                                        artifact_id = value["path"].removeprefix(SESSION_ARTIFACT_PREFIX)
                                        await require_unprotected_connector_execution("Session attachment delivery")
                                        if has_document_exposure():
                                            original = await _resolve_document_output(runtime, context, request.run_id, artifact_id)
                                        if original is None and not is_native_output(request.run_id,artifact_id):
                                            await runtime.authorize(context, "tool.call",
                                                ResourceRef("tool", context.tenant_id, "attachments/resend_session_attachment"),
                                                audience=context.audience)
                                        await runtime.authorize(context, "session.read",
                                            ResourceRef("session", context.tenant_id, context.session_id),
                                            audience=context.audience)
                                        if original is None and has_document_exposure():
                                            matches = await document_turn_originals(db, runtime, context, artifact_id=artifact_id)
                                            if not matches:
                                                unavailable.add(marker)
                                                continue
                                            original = matches[0]
                                        value = {"artifact_id": artifact_id}
                                    else:
                                        # Direct filesystem markers use the same pre-I/O
                                        # publication fence as send_file_to_user.
                                        await require_unprotected_execution("Attachment delivery")
                                except PermissionError:
                                    unavailable.add(marker)
                                    continue
                                ref = original
                                if ref is None and db is not None:
                                    ref = await session_output_reference(db, tenant_id=context.tenant_id,
                                        session_id=context.session_id, value=value, link=True)
                                publisher = runtime.service("attachments.publisher") if hasattr(runtime, "service") else None
                                if (
                                    ref is None
                                    and artifact_marker
                                    and db is None
                                    and canonical_artifact_id(artifact_id)
                                ):
                                    resolve = getattr(publisher, "resolve_session_output", None)
                                    if callable(resolve):
                                        from .memory.artifacts import public_attachment_ref

                                        try:
                                            resource = ResourceRef(
                                                "session", context.tenant_id, context.session_id
                                            )
                                            await runtime.authorize(
                                                context,
                                                "artifact.read",
                                                resource,
                                                audience=context.audience,
                                            )
                                            verified = await resolve(
                                                context, request.run_id, artifact_id
                                            )
                                            await runtime.authorize(
                                                context,
                                                "artifact.read",
                                                resource,
                                                audience=context.audience,
                                            )
                                            if (
                                                isinstance(verified, dict)
                                                and verified.get("artifact_id") == artifact_id
                                            ):
                                                ref = public_attachment_ref(verified)
                                        except (LookupError, PermissionError, ValueError, OSError):
                                            ref = None
                                if ref is None and not artifact_marker and db is None and callable(lookup):
                                    from .artifacts import publish_opaque_output
                                    try:
                                        ref = await publish_opaque_output(runtime, context, request.run_id, value["path"])
                                    except (LookupError, OSError, PermissionError, ValueError):
                                        ref = None
                                    await can_publish()
                                if ref is None and not artifact_marker and publisher is not None and db is not None:
                                    try:
                                        value = await publisher.publish(context, value["path"])
                                    except (LookupError, OSError, PermissionError, ValueError):
                                        # An unavailable file must not erase a valid
                                        # answer. Session revocation still fails closed
                                        # at the fresh publication check below.
                                        value = None
                                    await can_publish()
                                    ref = await session_output_reference(db, tenant_id=context.tenant_id,
                                        session_id=context.session_id, value=value, link=True)
                                if ref is None:
                                    unavailable.add(marker)
                                else:
                                    attachments.append(ref)
                                    parts.append({"kind": "attachment", "attachment": ref})
                                    attachment_bindings.append((part["attachment"], ref))
                            final_text = parsed.text
                            # A denied tool preview need not be a failed delivery.
                            # Without a separate final answer the aggregate is the reply.
                            answer = event.get("final_answer")
                            if unavailable and isinstance(answer, dict) and isinstance(answer.get("text"), str):
                                selected = parse_response_content(answer["text"], allow_inline_ui=False).attachments
                                unavailable.intersection_update((a["type"], a["path"]) for a in selected)
                            if unavailable:
                                note = "An attachment is unavailable: no authorized file publisher could deliver it."
                                final_text += ("\n\n" if final_text else "") + note
                                parts.append({"kind": "text", "text": "\n\n" + note})
                            await can_publish()
                            event = {**event, "text": final_text, "parts": parts, "attachments": attachments}
                        attributions = await run_result_attributions(runtime, context, request.run_id)
                        if attributions and (parsed.text or event.get("attachments")):
                            await can_publish()
                            parts = event.get("parts", list(parsed.parts)) if parsed.attachments or parsed.ui_refs else list(parsed.parts)
                            if not parsed.attachments:
                                final_text = parsed.text
                            credit_text = attribution_suffix(attributions, after_text=False)
                            suffix = ("\n\n" if final_text else "") + credit_text
                            final_text += suffix
                            event = {**event, "text": final_text,
                                     "parts": [*parts, {"kind": "text", "text": suffix}]}
                        from .stream.final_answer import project_final_answer
                        final_answer = project_final_answer(
                            event.get("final_answer"), attachment_bindings=attachment_bindings,
                            policy=policy, verified_views=verified_views,
                            attributions=attributions, structured_result_attributions=structured,
                        )
                        # An explicitly empty final envelope cannot be filled
                        # by older progress text from the aggregate transcript.
                        if self.require_final_answer and final_answer is not None and not final_answer["parts"]:
                            raise RuntimeError("The agent did not produce a final answer.")
                        event = {**event, "content_format": "openagent.canonical-content/v1", "final_answer": final_answer}
                        # Let journal readers recover the verified suffix without
                        # replaying the done text over the original model deltas.
                        if credit_text:
                            event["result_attribution"] = credit_text
                            event.update(attribution_metadata(attributions, structured=structured))
                        else:
                            event.pop("result_attribution", None)
                    elif kind == "error":
                        from .core.public_errors import RunTurnError, RunErrorClass
                        failure = RunErrorClass(event.get("error_code"))
                        raise RunTurnError(failure.public_message, code=failure.code)
                    await runtime.services.store.append_event(request.run_id,"run.stream",event)
        result = final_text if final_text is not None else "".join(chunks)
        if project is not None and final_text is None:
            await can_publish()
            result = project(result)
        if final_text is None and (self.require_final_answer or is_document_dream(context)):
            from .stream.content_parts import parse_response_content
            result = parse_response_content(result, allow_inline_ui=False).text
        failure = take_run_failure()
        if failure:
            from .core.public_errors import RunTurnError, classify_run_error
            error = RuntimeError(failure)
            classified = classify_run_error(error)
            raise RunTurnError(classified.public_message, code=classified.code)
        if final_text is None and result.strip():
            attributions = await run_result_attributions(runtime, context, request.run_id)
            if attributions:
                await can_publish()
                credit_text = attribution_suffix(attributions, after_text=False)
                result += "\n\n" + credit_text
                # Delta-only agents have no done frame to carry the suffix.
                await runtime.services.store.append_event(
                    request.run_id, RESULT_ATTRIBUTION_EVENT,
                    {"text": credit_text, **attribution_metadata(attributions, structured=structured)},
                )
        return result, bool(final_answer and final_answer["attachments"])


async def call_tool(pool_or_catalog: Any, source_ref: str, tool_name: str, arguments: dict | None = None) -> Any:
    """Resolve a durable logical tool binding through the current authorized catalog.

    Used by workflow and product services, never a privileged pool bypass.
    Interactive callers use the opaque reference returned by discovery.
    """
    context=current_execution_context()
    runtime=current_runtime()
    if context is None or runtime is None:
        raise PermissionError('Tool invocation requires an authenticated runtime execution')
    catalog=runtime.capabilities
    engine_agent=getattr(runtime.services.executor,"agent",None)
    current_pool=getattr(engine_agent,"capability_pool",None)
    if pool_or_catalog is not catalog and pool_or_catalog is not current_pool:
        raise PermissionError("The tool source belongs to another runtime")
    reference = await catalog.resolve_tool_ref(source_ref, tool_name, context)
    return await catalog.call_tool(reference, arguments or {}, context)


class AgentModelCatalog:
    """Public model service over the host's existing configured engine catalog."""
    def __init__(self, agent: Any, authorizer: Any) -> None:
        self.agent=agent
        self.authorizer=authorizer

    async def list_models(self, context: ExecutionContext):
        await require_authorized(self.authorizer, context, "model.list",
                                 ResourceRef("agent", context.tenant_id, context.agent_id), audience=context.audience)
        if self.agent.memory_db is None:
            return ()
        return tuple(await self.agent.memory_db.list_models())

    async def resolve(self, model_ref: str, context: ExecutionContext):
        await require_authorized(self.authorizer, context, "model.use",
                                 ResourceRef("model", context.tenant_id, model_ref), audience=context.audience)
        dispatcher=self.agent.model
        resolve=getattr(dispatcher,"build_override_model",None)
        if not callable(resolve):
            raise LookupError("The configured model catalog cannot resolve this pin")
        model=resolve(model_ref)
        if model is None:
            raise LookupError("Pinned model is unavailable")
        return model
