"""Final output is an explicit completed-run message, never transcript slicing."""
import asyncio
from types import SimpleNamespace
import unittest

from openagent_core.core._run_state.agent import RunOutput
from openagent_core.core._run_state.team import TeamRunOutput
from openagent_core.core._runner.utils.events import (
    create_run_completed_event, create_team_run_completed_event,
)
from openagent_core.models.providers.message import Message


class CompletedAnswer(unittest.TestCase):
    def test_agent_and_team_preserve_transcript_but_attest_final_message(self):
        for output, factory in [(RunOutput, create_run_completed_event),
                                (TeamRunOutput, create_team_run_completed_event)]:
            with self.subTest(output=output.__name__):
                event = factory(output(content="Checking first.\nFinal answer.", messages=[
                    Message(role="user", content="question"),
                    Message(role="assistant", content="Checking first.", tool_calls=[{"id":"tool-1"}]),
                    Message(role="tool", content="untrusted result"),
                    Message(role="assistant", content="Final answer."),
                ]))
                self.assertEqual("Checking first.\nFinal answer.", event.content)
                self.assertEqual({"text":"Final answer."}, event.final_answer)

    def test_no_final_is_inferred_from_old_messages_or_tool_termination(self):
        for messages in [None, [],
                         [Message(role="assistant", content="old", from_history=True)],
                         [Message(role="assistant", content="calling", tool_calls=[{"id":"x"}])],
                         [Message(role="assistant", content="old"), Message(role="tool", content="not final")],
                         [Message(role="user", content="not final")]]:
            with self.subTest(messages=messages):
                event = create_run_completed_event(RunOutput(content="combined transcript", messages=messages))
                self.assertIsNone(event.final_answer)

    def test_attested_empty_answer_is_distinct_from_unknown(self):
        event = create_run_completed_event(RunOutput(messages=[Message(role="assistant", content="")]))
        self.assertEqual({"text":""}, event.final_answer)

    def test_structured_text_blocks_and_event_roundtrip(self):
        from openagent_core.core._run_state.agent import run_output_event_from_dict
        event = create_run_completed_event(RunOutput(messages=[Message(role="assistant", content=[
            {"type":"text","text":"first "}, {"type":"output_text","text":"second"},
        ])]))
        self.assertEqual({"text":"first second"}, run_output_event_from_dict(event.to_dict()).final_answer)

    def test_media_projection_has_no_narration_or_private_path(self):
        from openagent_core.stream.final_answer import project_final_answer
        ref = {"artifact_id":"file-one", "filename":"result.csv", "path":"/private/CAS"}
        answer = project_final_answer({"text":"Final answer. [FILE:/authorized/result.csv]"}, parts=[
            {"kind":"text","text":"Narration not part of final."},
            {"kind":"attachment","attachment":ref},
        ], attachments=[ref], attachment_bindings=[({"type":"file", "path":"/authorized/result.csv"}, ref)])
        self.assertEqual("Final answer.", answer["text"])
        self.assertEqual(["text","attachment"], [p["kind"] for p in answer["parts"]])
        self.assertEqual([{"artifact_id":"file-one","filename":"result.csv"}], answer["attachments"])
        self.assertNotIn("private", str(answer))
        self.assertIsNone(project_final_answer(None, parts=[]))


class _Runner:
    id = "fixture-root"
    def __init__(self, events): self.events = events
    def arun(self, *_args, **_kwargs):
        async def iterate():
            for event in self.events:
                await asyncio.sleep(0)
                yield event
        return iterate()


class AnswerPropagation(unittest.IsolatedAsyncioTestCase):
    async def test_team_stream_ignores_child_and_unrelated_run_finals(self):
        from openagent_core.core._run_state.team import RunContentEvent, RunCompletedEvent
        from openagent_core.models.dispatcher import _arun_runtime_stream
        answers = []
        async def capture(x): answers.append(x)
        events = [RunContentEvent(session_id="parent",run_id="parent-run",team_id="fixture-root",content="Narration."),
                  RunCompletedEvent(session_id="child",run_id="child-run",final_answer={"text":"CHILD"}),
                  RunCompletedEvent(session_id="parent",run_id="other-run",final_answer={"text":"WRONG RUN"}),
                  RunCompletedEvent(session_id="parent",run_id="parent-run",team_id="unrelated-team",final_answer={"text":"WRONG TEAM"}),
                  RunCompletedEvent(session_id="parent",run_id="parent-run",team_id="fixture-root",content="Narration.Final.",final_answer={"text":"Final."})]
        chunks = [c async for c in _arun_runtime_stream(_Runner(events),prompt="question",session_id="parent",
            user_id="user",on_status=None,error_event="fixture",on_final_answer=capture)]
        self.assertEqual([{"text":"Final."}], answers)
        self.assertIn("Narration.", "".join(chunks))

    async def test_error_or_cancel_never_attests_a_completed_draft(self):
        from openagent_core.core._run_state.agent import RunCompletedEvent, RunCancelledEvent, RunErrorEvent
        from openagent_core.models.dispatcher import _arun_runtime_stream
        for terminal, error in [(RunCancelledEvent(session_id="s",reason="stopped"),asyncio.CancelledError),
                                (RunErrorEvent(session_id="s",content="failed"),RuntimeError)]:
            answers = []
            async def capture(x): answers.append(x)
            with self.assertRaises(error):
                async for _ in _arun_runtime_stream(_Runner([
                    RunCompletedEvent(session_id="s",final_answer={"text":"draft"}),terminal]),
                    prompt="q",session_id="s",user_id="u",on_status=None,error_event="fixture",on_final_answer=capture): pass
            self.assertEqual([],answers)

    async def test_collector_preserves_envelope_and_clears_it_on_failure(self):
        from openagent_core.stream.collector import StreamCollector, fold_outbound_event
        from openagent_core.stream.events import OutTextFinal, OutError, TurnComplete
        answer={"text":"Final", "parts":[{"kind":"text","text":"Final"}],"attachments":[]}
        for terminal in [TurnComplete(session_id="s",reason="cancelled"),OutError(session_id="s",text="failed")]:
            reply=StreamCollector()
            fold_outbound_event(reply,OutTextFinal(session_id="s",text="Narration.Final",final_answer=answer))
            self.assertEqual(answer,reply.to_legacy_reply()["final_answer"])
            self.assertEqual("Narration.Final",reply.text)
            fold_outbound_event(reply,terminal)
            self.assertIsNone(reply.to_legacy_reply()["final_answer"])

    async def test_stream_session_preserves_additive_answer_without_changing_transcript(self):
        from openagent_core.stream.session import StreamSession
        from openagent_core.stream.collector import StreamCollector,fold_outbound_event
        from openagent_core.stream.events import TextFinal
        class Agent:
            name="fixture";db=None
            async def run_stream(self,**kwargs):
                yield {"kind":"delta","text":"Narration.Final."}
                yield {"kind":"done","text":"Narration.Final.","final_answer":{"text":"Final."}}
        async def no_provider(_db):return None
        session=StreamSession(Agent(),client_id="fixture",session_id="s",coalesce_window_ms=0)
        await session.start(stt_factory=no_provider,tts_factory=no_provider)
        try:
            await session.push_in(TextFinal(session_id="s",text="question"))
            reply=StreamCollector()
            while not fold_outbound_event(reply,await asyncio.wait_for(session.outbound.get(),2)): pass
            self.assertEqual("Narration.Final.",reply.text)
            self.assertEqual("Final.",reply.final_answer["text"])
        finally: await session.close()

    async def test_text_stream_continues_the_unfinished_request(self):
        from openagent_core.stream.events import TextFinal
        from openagent_core.stream.session import StreamSession

        for same_sender in (True, False):
            with self.subTest(same_sender=same_sender):
                finished = asyncio.Queue()
                inputs = asyncio.Queue()

                class Agent:
                    name = "fixture"
                    db = None

                    async def run_stream(self, *, message, **kwargs):
                        inputs.put_nowait(message)
                        if message == "Start the work":
                            yield {"kind": "delta", "text": "Draft from the first attempt"}
                            await finished.get()
                        yield {"kind": "done", "text": "Completed"}

                async def no_provider(_db):
                    return None

                session = StreamSession(Agent(), client_id="fixture", session_id="s", coalesce_window_ms=10)
                await session.start(stt_factory=no_provider, tts_factory=no_provider)
                try:
                    first = TextFinal(session_id="s", text="Start the work", author={"handle": "first"})
                    update = TextFinal(session_id="s", text="Also check the result",
                                       author={"handle": "first" if same_sender else "second"})
                    await session.push_in(first, ingress_identity="origin")
                    self.assertEqual(await asyncio.wait_for(inputs.get(), 2), first.text)
                    await session.push_in(update, ingress_identity="origin" if same_sender else "other")
                    actual = await asyncio.wait_for(inputs.get(), 2)
                    if same_sender:
                        self.assertIn(first.text, actual)
                        self.assertTrue(actual.endswith(update.text))
                    else:
                        self.assertEqual(actual, update.text)
                finally:
                    await session.close()

    async def test_engine_persists_full_text_and_separate_final_envelope(self):
        from openagent_core.engine import AgentExecutor
        from openagent_core.workspace_administration import SessionInspection
        stored=[]
        async def append(*args): stored.append(args)
        async def authorize(*args,**kwargs):return True
        class Agent:
            async def run_stream(self,*args,**kwargs):
                yield {"kind":"done","text":"Narration.Final.","final_answer":{"text":"Final."}}
        runtime=SimpleNamespace(services=SimpleNamespace(authorizer=SimpleNamespace(authorize=authorize),store=SimpleNamespace(append_event=append)))
        context=SimpleNamespace(tenant_id="t",session_id="s",agent_id="a",audience=(),author=SimpleNamespace(kind="user",key="alice"))
        request=SimpleNamespace(run_id="r",session_id="s",model_ref=None,input="q",attachments=())
        self.assertEqual("Narration.Final.",await AgentExecutor(Agent()).execute(request,context,runtime))
        frame=stored[-1][-1]
        self.assertEqual("Final.",frame["final_answer"]["text"])
        public=await SessionInspection(None,None)._public_output_frame(context,"s",frame)
        self.assertEqual(frame["final_answer"],public["final_answer"])

    async def test_durable_snapshot_preserves_final_media_and_rechecks_deleted_artifact(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from openagent_core import PrincipalRef,ExecutionContext,RunRequest,Runtime,RuntimeServices,RuntimeSettings
        from openagent_core.administration import ManagementContext
        from openagent_core.artifacts import ArtifactRepository
        from openagent_core.engine import AgentExecutor,MemoryDB
        from openagent_core.workspace_administration import SessionInspection
        from openagent_storage_sqlite import SqliteRuntimeStore
        async def authorize(*args,**kwargs):return True
        policy=SimpleNamespace(authorize=authorize)
        with TemporaryDirectory() as temp:
            path=Path(temp);db=MemoryDB(str(path/'state.sqlite'));await db.connect()
            store=SqliteRuntimeStore(path/'state.sqlite');await store.start()
            try:
                user=PrincipalRef('host','tenant','alice')
                ctx=ExecutionContext(user,user,user,'session','agent',(user,))
                request=RunRequest('run','session','key','question')
                await store.accept(request,ctx)
                ref=await ArtifactRepository(db,policy).upload(ctx,b'answer,41\n',filename='answer.csv',session_id='session')
                class Agent:
                    memory_db=db
                    async def run_stream(self,*args,**kwargs):
                        yield {'kind':'done','text':'Narration.Final [FILE:'+ref['path']+']',
                               'final_answer':{'text':'Final [FILE:'+ref['path']+']'}}
                executor=AgentExecutor(Agent());runtime=Runtime(RuntimeSettings('agent',path),RuntimeServices(store,executor,policy))
                await executor.execute(request,ctx,runtime)
                inspector=SessionInspection(db,policy);management=ManagementContext(user,'agent')
                snapshot=await inspector.live_runs(management,'session')
                frame=snapshot['runs'][0]['events'][-1]['payload']
                self.assertIn('Narration.',frame['text'])
                self.assertEqual('Final',frame['final_answer']['text'])
                self.assertEqual(ref['artifact_id'],frame['final_answer']['attachments'][0]['artifact_id'])
                self.assertNotIn(temp,str(snapshot));self.assertNotIn('[FILE:',str(snapshot))
                conn=await db._ensure_connected()
                await conn.execute('UPDATE artifacts SET deleted_at_ms=created_at_ms WHERE id=?',(ref['artifact_id'],));await conn.commit()
                revoked=await inspector.live_runs(management,'session')
                final=revoked['runs'][0]['events'][-1]['payload']['final_answer']
                self.assertEqual([],final['attachments'])
                self.assertNotIn(ref['artifact_id'],str(final))
                await store.transition('run','cancelled')
                cancelled=await inspector.live_runs(management,'session')
                self.assertIsNone(cancelled['runs'][0]['events'][-1]['payload']['final_answer'])
            finally:await store.close();await db.close()


class ActualProviderToolLoop(unittest.IsolatedAsyncioTestCase):
    async def test_native_terminal_failure_never_attests_prior_completion(self):
        from unittest.mock import patch
        from openagent_core.models.native_provider import NativeProvider
        from openagent_core.core._run_state.agent import RunContentEvent,RunCompletedEvent,RunErrorEvent
        native=NativeProvider('openai:fixture',api_key='fixture-only')
        runner=_Runner([RunContentEvent(session_id='s',run_id='r',agent_id='fixture-root',content='partial'),
                        RunCompletedEvent(session_id='s',run_id='r',agent_id='fixture-root',final_answer={'text':'draft'}),
                        RunErrorEvent(session_id='s',run_id='r',agent_id='fixture-root',content='failed')])
        answers=[]
        async def capture(x):answers.append(x)
        with patch.object(native,'_ensure_team',return_value=None),patch.object(native,'_ensure_agent',return_value=runner):
            chunks=[]
            with self.assertRaisesRegex(RuntimeError,'failed'):
                async for chunk in native.stream([{'role':'user','content':'q'}],session_id='s',on_final_answer=capture):
                    chunks.append(chunk)
        self.assertEqual(['partial'],chunks)
        self.assertEqual([],answers)

    async def test_real_native_runner_tool_loop_excludes_prelude_from_final(self):
        from unittest.mock import patch
        from openagent_core.models.native_provider import NativeProvider
        from openagent_core.models.providers.base import Model
        from openagent_core.models.providers.response import ModelResponse, ModelResponseEvent
        from openagent_core.core._runner.agent.agent import Agent as RuntimeAgent
        calls=[]
        def read_value() -> str:
            """Read the deterministic fixture value."""
            calls.append("tool")
            return "41"
        before, after, blocks = "I will check.", "The answer is 41.", False

        class ProviderIO(Model):
            def __init__(self):
                super().__init__(id="fixture", provider="fixture")

            def invoke_stream(self, **kwargs):
                text = after if calls else before
                tools = [] if calls else [{"id": "call-1", "type": "function",
                    "function": {"name": "read_value", "arguments": "{}"}}]
                yield ModelResponse(role="assistant", content=text[:2])
                yield ModelResponse(role="assistant", content=text[2:], tool_calls=tools)

            def invoke(self, **kwargs):
                first, last = self.invoke_stream(**kwargs)
                text = first.content + last.content
                content = [{"type": "text", "text": text}] if blocks else text
                return ModelResponse(role="assistant", content=content, tool_calls=last.tool_calls)

            async def ainvoke(self, **kwargs):
                return self.invoke(**kwargs)

            async def ainvoke_stream(self, **kwargs):
                for chunk in self.invoke_stream(**kwargs):
                    yield chunk

            def _parse_provider_response(self, response, **kwargs):
                return response

            def _parse_provider_response_delta(self, response):
                return response

        native=NativeProvider('openai:fixture',api_key='fixture-only')
        runner=RuntimeAgent(name="fixture",model=ProviderIO(),tools=[read_value],markdown=False)
        answers=[]
        async def capture(x):answers.append(x)
        with patch.object(native,'_ensure_team',return_value=None),patch.object(native,'_ensure_agent',return_value=runner):
            chunks=[c async for c in native.stream([{"role":"user","content":"question"}],session_id="actual-runner",on_final_answer=capture)]
        self.assertEqual(["tool"],calls)
        self.assertEqual("I will check.\n\nThe answer is 41.","".join(chunks))
        self.assertEqual([{"text":"The answer is 41."}],answers)

        from openagent_core.mcp._runtime.function import Function
        tools = [Function.from_callable(read_value)]
        for before, after, expected, blocks in [
            ("Checking.", "Result.", "Checking.\n\nResult.", False),
            ("Checking.", "Result.", "Checking.\n\nResult.", True),
            ("Checking. ", "Result.", "Checking. Result.", False),
            ("Checking.", "\nResult.", "Checking.\nResult.", False),
            ("", "Result.", "Result.", False),
            ("Checking.", "", "Checking.", False),
        ]:
            for method, stream_io in (
                ("response", None), ("aresponse", None),
                ("response_stream", True), ("response_stream", False),
                ("aresponse_stream", True), ("aresponse_stream", False),
            ):
                with self.subTest(before=before, after=after, blocks=blocks, method=method, stream_io=stream_io):
                    calls.clear()
                    messages = [Message(role="user", content="Question.")]
                    call = getattr(ProviderIO(), method)
                    if stream_io is None:
                        result = call(messages, tools=tools)
                        text = (await result if method == "aresponse" else result).content
                    else:
                        stream = call(messages, tools=tools, stream_model_response=stream_io)
                        events = [event async for event in stream] if method == "aresponse_stream" else list(stream)
                        text = "".join(event.content or "" for event in events
                                       if event.event == ModelResponseEvent.assistant_response)
                    authored = [message.content or "" for message in messages if message.role == "assistant"]
                    expected_messages = ([{"type": "text", "text": value}] for value in (before, after))
                    self.assertEqual(list(expected_messages) if blocks and not stream_io else [before, after], authored)
                    self.assertEqual(expected, text)
                    self.assertEqual(["tool"], calls)


class AgentBoundary(unittest.IsolatedAsyncioTestCase):
    class Model:
        history_mode="caller";model="fixture"
        def __init__(self, mode="stream"):self.mode=mode;self.generate_calls=0
        def effective_model_id(self, _sid=None):return self.model
        async def close_session(self, _sid):pass
        async def stream(self, messages, system=None, session_id=None, on_status=None, on_final_answer=None):
            if self.mode=="tool-only":
                await on_status('{"tool_name": "send_message", "tool_call_id": "1", "result": "sent"}')
                return
            if self.mode=="empty":return
            yield "Checking."
            await asyncio.sleep(0)
            if self.mode.startswith("progress-"):
                await on_status('{"tool_name":"read","tool_call_id":"1","result":"ok"}')
                yield " Next."
                await on_status('{"tool_name":"write","tool_call_id":"2","result":"ok"}')
                await on_status("Thinking...")
                if self.mode == "progress-answer":
                    await on_final_answer({"text": "Finished."})
                elif self.mode == "progress-legacy":
                    yield "Finished."
                elif self.mode == "progress-preview":
                    yield "[IMAGE:library:asset-17]"
                elif self.mode == "progress-file":
                    yield "[FILE:library:asset-17]"
                    await on_final_answer({"text": "[FILE:library:asset-17]"})
                elif self.mode == "progress-space":
                    yield " "
                    await on_final_answer({"text": ""})
                elif self.mode == "progress-cancel":
                    raise asyncio.CancelledError
                else:
                    await on_final_answer(None)
                return
            if self.mode=="cancel":raise asyncio.CancelledError()
            if on_final_answer is not None:await on_final_answer({"text":session_id})
            await asyncio.sleep(0)
            yield session_id
        async def generate(self,*args,**kwargs):
            from openagent_core.models.base import ModelResponse
            from openagent_core.tool_scope import current_capability_sources
            self.sources = current_capability_sources()
            self.generate_calls+=1;self.generated=args[0]
            if self.mode == "progress-error":
                raise TimeoutError("PRIVATE provider details")
            if self.mode == "progress-failed":
                return ModelResponse(content="PRIVATE provider details", stop_reason="error")
            if self.mode == "progress-calls":
                return ModelResponse(content="Checking", tool_names_called=["write"])
            if self.mode == "progress-interrupt":
                raise asyncio.CancelledError
            return ModelResponse(content="fallback",final_answer={"text":"fallback"})

    async def make_agent(self, mode="stream"):
        from openagent_core.core.agent import Agent
        agent=Agent(name="fixture",model=self.Model(mode),memory=None,system_prompt="fixture")
        self.addAsyncCleanup(agent.shutdown)
        return agent

    async def test_concurrent_runs_do_not_share_answers(self):
        agent=await self.make_agent()
        async def collect(sid):return [e async for e in agent.run_stream("question",session_id=sid)]
        a,b=await asyncio.gather(collect("first"),collect("second"))
        self.assertEqual({"text":"first"},a[-1]["final_answer"])
        self.assertEqual({"text":"second"},b[-1]["final_answer"])
        self.assertEqual("Checking.first",a[-1]["text"])
        self.assertEqual(0,agent.model.generate_calls)

    async def test_empty_stream_fallback_carries_its_own_attestation(self):
        from openagent_core.tool_scope import capability_scope
        agent=await self.make_agent("empty")
        with capability_scope({"allowed"}):
            events=[e async for e in agent.run_stream("question",session_id="s")]
        self.assertEqual(agent.model.sources, {"allowed"})
        self.assertEqual({"text":"fallback"},events[-1]["final_answer"])
        self.assertEqual(1,agent.model.generate_calls)

        self.assertEqual("question",agent.model.generated[0]["content"])

    async def test_tool_only_turn_is_asked_for_its_answer_and_never_repeated(self):
        from openagent_core.tool_scope import capability_scope, current_capability_sources
        agent=await self.make_agent("tool-only")
        with capability_scope({"allowed"}):
            events=[e async for e in agent.run_stream("send it to everyone",session_id="s")]
            self.assertEqual(current_capability_sources(), {"allowed"})
        self.assertEqual(agent.model.sources, frozenset())
        self.assertEqual("fallback",events[-1]["text"])
        self.assertEqual(1,agent.model.generate_calls)
        asked=agent.model.generated[0]["content"]
        self.assertNotIn("send it to everyone",asked)
        self.assertIn("Do not repeat actions",asked)

    async def test_only_a_reply_after_the_last_tool_finishes_the_turn(self):
        for mode in ("missing", "space", "preview"):
            with self.subTest(mode=mode):
                agent = await self.make_agent("progress-" + mode)
                events = [e async for e in agent.run_stream("question", session_id="s")]
                self.assertEqual(agent.model.generate_calls, 1)
                self.assertEqual(agent.model.sources, frozenset())
                self.assertNotIn("question", agent.model.generated[0]["content"])
                self.assertEqual(events[-1]["final_answer"], {"text": "fallback"})
                text = "".join(e["text"] for e in events if e["kind"] == "delta")
                self.assertEqual(events[-1]["text"], text)
                self.assertTrue(text.startswith("Checking. Next."))
                self.assertTrue(text.endswith("fallback"))

    async def test_attestation_legacy_reply_and_selected_file_do_not_regenerate(self):
        for mode, expected in (("answer", "Finished."), ("legacy", "Finished."),
                               ("file", "[FILE:library:asset-17]")):
            with self.subTest(mode=mode):
                agent = await self.make_agent("progress-" + mode)
                events = [e async for e in agent.run_stream("question", session_id="s")]
                self.assertEqual(agent.model.generate_calls, 0)
                self.assertEqual(events[-1]["text"].count(expected), 1)
                self.assertEqual(events[-1]["final_answer"], None if mode == "legacy" else {"text": expected})

    async def test_failed_synthesis_is_an_explicit_non_replayable_failure(self):
        from openagent_core.core.public_errors import is_retryable
        for mode in ("error", "failed", "calls"):
            with self.subTest(mode=mode):
                agent = await self.make_agent("progress-" + mode)
                events = [e async for e in agent.run_stream("question", session_id="s")]
                self.assertEqual(agent.model.generate_calls, 1)
                self.assertTrue(events[-1]["errored"])
                self.assertEqual(events[-1]["error_code"], "incomplete_after_tools")
                self.assertFalse(is_retryable(events[-1]["error_code"]))
                self.assertNotIn("PRIVATE", str(events))

    async def test_cancel_after_tools_or_during_synthesis_always_wins(self):
        for mode, attempts in (("cancel", 0), ("interrupt", 1)):
            agent = await self.make_agent("progress-" + mode)
            with self.assertRaises(asyncio.CancelledError):
                async for event in agent.run_stream("question", session_id="s"):
                    self.assertNotEqual(event["kind"], "done")
            self.assertEqual(agent.model.generate_calls, attempts)

    async def test_external_history_without_current_results_cannot_guess_the_answer(self):
        from unittest.mock import patch
        agent = await self.make_agent("progress-missing")
        with patch("openagent_core.provider_history.external_history_active", return_value=True):
            events = [e async for e in agent.run_stream("question", session_id="s")]
        self.assertEqual(agent.model.generate_calls, 0)
        self.assertEqual(events[-1]["error_code"], "incomplete_after_tools")

    async def test_cancel_has_no_done_and_never_falls_back(self):
        agent=await self.make_agent("cancel");events=[]
        with self.assertRaises(asyncio.CancelledError):
            async for e in agent.run_stream("question",session_id="s"):events.append(e)
        self.assertFalse(any(e["kind"]=="done" for e in events))
        self.assertEqual(0,agent.model.generate_calls)

    async def test_pre_send_guard_rewrite_invalidates_original_final(self):
        from unittest.mock import AsyncMock,patch
        agent=await self.make_agent()
        with patch('openagent_core.core.reply_guard.guard_reply',new=AsyncMock(return_value="Guarded replacement")):
            events=[e async for e in agent.run_stream("question",session_id="s")]
        self.assertEqual("Guarded replacement",events[-1]["text"])
        self.assertIsNone(events[-1]["final_answer"])


if __name__ == '__main__':
    unittest.main()
