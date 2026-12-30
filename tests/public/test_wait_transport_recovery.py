"""Transient transport retries are confined to trusted repeatable wait probes."""
import asyncio
import time
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from aiohttp import web
from aiohttp.test_utils import TestServer
import httpx

from openagent_core import CapabilityCatalog, ExecutionContext, FunctionSource, PrincipalRef, ToolDefinition
from openagent_core.capabilities import TransientToolTransportError
from openagent_core.mcp.scoped_http import McpHttpGrant, ScopedHttpMcpSource, _transient_transport
from openagent_core.operations import WaitStep, _execute_step_once


class WaitTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_actual_mcp_http503_is_sanitized_but_auth_failures_are_permanent(self):
        status = 503
        class Grants:
            async def issue(self, context, tool):
                return McpHttpGrant('binding', time.time() + 60, 'private-fixture-bearer')
            async def valid(self, context, tool, binding):
                return True
        async def serve(request):
            return web.Response(status=status, text='private response body')
        app = web.Application()
        app.router.add_route('*', '/mcp', serve)
        async with TestServer(app) as server:
            source = ScopedHttpMcpSource(str(server.make_url('/mcp')), Grants())
            with self.assertRaises(TransientToolTransportError) as caught:
                await source.call_tool('read', {}, None)
            self.assertNotIn('private', str(caught.exception))
            self.assertNotIn(str(server.make_url('/mcp')), str(caught.exception))
            status = 403
            try:
                await source.call_tool('read', {}, None)
            except BaseException as error:
                self.assertFalse(_transient_transport(error))
                self.assertNotIsInstance(error, TransientToolTransportError)
            else:
                self.fail('Authentication failure must not succeed')

    async def test_real_runtime_retries_http503_poll_with_safe_durable_receipt(self):
        import test_staged_operations as staged
        from openagent_core import RunRequest
        from openagent_core.operations import CompleteOperation
        await staged.OperationsTests.asyncSetUp(self)
        calls = 0
        class Grants:
            async def issue(self, context, tool):
                return McpHttpGrant('binding', time.time() + 60, 'private-fixture-bearer')
            async def valid(self, context, tool, binding):
                return True
        async def serve(request):
            nonlocal calls
            if request.method != 'POST':
                return web.Response(status=405)
            body = await request.json()
            if 'id' not in body:
                return web.Response(status=202)
            if body['method'] == 'initialize':
                result = {'protocolVersion': body['params']['protocolVersion'], 'capabilities': {'tools': {}},
                          'serverInfo': {'name': 'fixture', 'version': '1'}}
            elif body['method'] == 'tools/list':
                result = {'tools': [{'name': 'read', 'description': 'Read receipt', 'inputSchema': {'type': 'object'}}]}
            elif body['method'] == 'tools/call':
                calls += 1
                self.assertEqual(body['params']['arguments'], {'id': 'receipt-a'})
                if calls == 1:
                    return web.Response(status=503)
                result = {'content': [{'type': 'text', 'text': 'ready'}], 'structuredContent': {'ready': True}}
            else:
                return web.Response(status=400)
            return web.json_response({'jsonrpc': '2.0', 'id': body['id'], 'result': result})
        app = web.Application()
        app.router.add_route('*', '/mcp', serve)
        def next_step(state):
            return (CompleteOperation('Receipt ready') if 'wait' in state.results else
                    WaitStep('wait', 'records', 'read', {'id': 'receipt-a'},
                        until=lambda result: result['structuredContent']['ready'], interval_seconds=.1))
        runtime = await staged.OperationsTests.runtime(self, next_step, {})
        async with TestServer(app) as server:
            source = ScopedHttpMcpSource(str(server.make_url('/mcp')), Grants())
            runtime.capabilities.revoke('records')
            runtime.capabilities.register('records', source, source, target_label='Records')
            await runtime.submit(RunRequest('run-a', self.context.session_id, 'request-a', '{"inputs":{}}'), self.context)
            self.assertEqual((await runtime.wait('run-a', self.context)).status, 'success')
        self.assertEqual(calls, 2)
        errors = [event.payload['error'] for event in await runtime.events('run-a', 0, self.context)
                  if event.kind == 'tool.completed' and 'error' in event.payload]
        self.assertEqual(errors, [{'error_type': 'TransientToolTransportError', 'effects': 'none', 'retry_allowed': True}])

    def runtime(self, function, *, effects=frozenset()):
        class Policy:
            async def authorize(self, *args, **kwargs):
                return True
        p = PrincipalRef('host-a', 'tenant-a', 'owner-a')
        self.context = ExecutionContext(p, p, p, 'session-a', 'agent-a', (p,))
        catalog = CapabilityCatalog(Policy())
        source = FunctionSource((ToolDefinition('read', 'Read a receipt', {}, effects=effects),), {'read': function})
        catalog.register('records', source, source, target_label='Records', trusted_effects=effects)
        return SimpleNamespace(capabilities=catalog, services=SimpleNamespace(executor=None))

    async def execute(self, runtime, step):
        from openagent_core.runtime import _current_context, _current_runtime
        token = _current_context.set(self.context)
        runtime_token = _current_runtime.set(runtime)
        try:
            return await _execute_step_once(runtime, None, step)
        finally:
            _current_context.reset(token)
            _current_runtime.reset(runtime_token)

    async def test_wait_retries_known_transient_and_rechecks_same_receipt(self):
        calls = []
        async def read(args, context):
            calls.append(args)
            if len(calls) == 1:
                raise TransientToolTransportError()
            return {'ready': True}
        runtime = self.runtime(read)
        result = await self.execute(runtime, WaitStep('wait', 'records', 'read', {'id': 'receipt-a'},
            until=lambda value: value['ready'], interval_seconds=.1, timeout_seconds=1))
        self.assertTrue(result['ready'])
        self.assertEqual(calls, [{'id': 'receipt-a'}] * 2)

    async def test_retries_do_not_reset_original_wait_timeout(self):
        calls = 0
        async def read(args, context):
            nonlocal calls
            calls += 1
            raise TransientToolTransportError()
        runtime = self.runtime(read)
        # Keep the event loop's real timeout. Advance its one deadline after
        # two retries, without relying on scheduler jitter in a 50 ms window.
        deadlines, intervals = [], []
        def deadline(seconds):
            self.assertEqual(seconds, .25)
            scope = asyncio.timeout(seconds)
            deadlines.append(scope)
            return scope
        async def pause(interval):
            intervals.append(interval)
            if len(intervals) == 3:
                deadlines[0].reschedule(asyncio.get_running_loop().time())
            await asyncio.sleep(0)
        clock = SimpleNamespace(timeout=deadline, sleep=pause)
        with patch("openagent_core.operations.asyncio", clock), self.assertRaises(TimeoutError):
            await self.execute(runtime, WaitStep('wait', 'records', 'read', {},
                until=lambda value: False, interval_seconds=.1, timeout_seconds=.25))
        self.assertEqual(len(deadlines), 1)
        self.assertTrue(deadlines[0].expired())
        self.assertEqual(intervals, [.1] * 3)
        self.assertEqual(calls, 3)

    async def test_cancel_auth_and_declared_effects_are_never_retried(self):
        for error in (PermissionError('revoked'), asyncio.CancelledError()):
            calls = []
            async def read(args, context):
                calls.append(args)
                raise error
            runtime = self.runtime(read)
            with self.assertRaises(type(error)):
                await self.execute(runtime, WaitStep('wait', 'records', 'read', {}, until=lambda value: False,
                    interval_seconds=.1, timeout_seconds=1))
            self.assertEqual(len(calls), 1)
        async def write(args, context):
            self.fail('A declared effect is not a wait probe')
        runtime = self.runtime(write, effects=frozenset({'record.write'}))
        with self.assertRaises(PermissionError):
            await self.execute(runtime, WaitStep('wait', 'records', 'read', {}, until=lambda value: False,
                interval_seconds=.1, timeout_seconds=1))

    def test_mixed_groups_and_permanent_http_statuses_are_not_transient(self):
        transient = httpx.ConnectError('private endpoint')
        self.assertTrue(_transient_transport(ExceptionGroup('transport', [transient])))
        self.assertFalse(_transient_transport(ExceptionGroup('mixed', [transient, PermissionError()])))
        self.assertFalse(_transient_transport(BaseExceptionGroup('cancel', [transient, asyncio.CancelledError()])))
        for status in (400, 401, 403, 404, 409, 422):
            response = httpx.Response(status, request=httpx.Request('POST', 'https://example.invalid/mcp'))
            self.assertFalse(_transient_transport(httpx.HTTPStatusError('private', request=response.request, response=response)))
