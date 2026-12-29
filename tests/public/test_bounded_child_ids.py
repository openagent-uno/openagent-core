"""Real delegation handler keeps bounded IDs and exact durable parent metadata."""
import asyncio
from types import SimpleNamespace
from unittest.mock import patch
import re

import pytest

from openagent_core.core.child_session import mint_child_session_id
from openagent_core.mcp.servers.delegation import handlers


@pytest.mark.parametrize('parent', ['ses_' + 'a' * 32, '根 session/' + 'é' * 2000])
@pytest.mark.parametrize('model', ['claude qa inference:claude-sonnet-4-6', 'Fornitore 日本語/à:modello Ω', 'x' * 4000])
def test_delegation_ids_are_bounded_unique_and_do_not_accumulate_parent(parent, model):
    root = parent
    seen = set()
    for _ in range(32):
        child = mint_child_session_id('delegation', {'parent_session_id': parent, 'model_id': model})
        assert len(child.encode()) <= 128 and re.fullmatch(r'[A-Za-z0-9_.:@-]+', child)
        assert child not in seen
        if root.startswith('ses_'):
            assert child.startswith(root + '::sub::')
        seen.add(child)
        parent = child


def test_real_delegate_handler_nested_three_levels_preserves_parent_model_and_owner():
    async def run():
        rows = {}
        routed = []
        calls = []
        model = 'provider 日本語 / account:' + ('long model ' * 100).rstrip()
        root = 'ses_' + 'a' * 32

        class DB:
            async def get_session(self, sid):
                return rows.get(sid, {'client_id': 'authorized-owner'})
            async def upsert_session(self, sid, **kwargs):
                rows[sid] = kwargs

        db = DB()

        class Agent:
            name = 'QA'
            model = SimpleNamespace(build_override_model=lambda label: routed.append(label) or label)
            async def run(self, *, message, session_id, model_override, **kwargs):
                assert model_override == model
                calls.append(session_id)
                depth = int(message)
                if depth:
                    tokens = handlers.install_context(session_id=session_id, pool=None, db=db, dispatcher=None,
                                                      agent=self, owner_handle='authorized-owner')
                    try:
                        result = await handlers.delegate_task(str(depth - 1), model_id=model)
                    finally:
                        handlers.reset_context(tokens)
                    assert result['status'] == 'ok', result
                return 'leaf'
            async def release_session(self, *_args, **_kwargs): pass

        agent = Agent()
        tokens = handlers.install_context(session_id=root, pool=None, db=db, dispatcher=None, agent=agent,
                                          owner_handle='authorized-owner')
        try:
            result = await handlers.delegate_task('2', model_id=model)
        finally:
            handlers.reset_context(tokens)
        assert result['status'] == 'ok', result
        assert len(calls) == 3 and len(set(calls)) == 3
        assert routed == [model] * 3
        for index, child in enumerate(calls):
            assert len(child.encode()) <= 128 and child.startswith(root + '::sub::')
            assert rows[child]['parent_session_id'] == (root if index == 0 else calls[index-1])
            assert rows[child]['client_id'] == 'authorized-owner'
            assert rows[child]['model'] == model
    # Deeper host envelopes are an explicit opt-in; ordinary workers stop at
    # one level. This fixture still qualifies bounded IDs at the deeper limit.
    with patch('openagent_core.core.child_session._MAX_DEPTH', 3):
        asyncio.run(run())


def test_a_delegation_that_failed_says_so_and_why():
    from unittest.mock import AsyncMock

    from openagent_core.core.child_session import ChildSessionResult

    async def run(result):
        tokens = handlers.install_context(session_id='ses_parent', pool=None, db=SimpleNamespace(), dispatcher=None,
                                          agent=SimpleNamespace(name='QA', model=None), owner_handle='owner')
        try:
            with patch('openagent_core.core.child_session.run_child_session', AsyncMock(return_value=result)):
                return await handlers.delegate_task('work', model_id='model')
        finally:
            handlers.reset_context(tokens)

    failed = asyncio.run(run(ChildSessionResult('child', '', failed=True, error='failed: the account has no credit',
                                                status='failed')))
    assert failed == {'status': 'error', 'model_id': 'model', 'error': 'failed: the account has no credit',
                      'child_session_id': 'child'}
    partial = asyncio.run(run(ChildSessionResult('child', 'half', failed=True, error=None, status='cancelled')))
    assert partial['status'] == 'error' and partial['error'] and partial['partial_answer'] == 'half'
    assert asyncio.run(run(ChildSessionResult('child', 'done')))['answer'] == 'done'


def test_an_admitted_child_run_reports_its_public_error():
    from openagent_core import ExecutionContext, PrincipalRef, RunRecord
    from openagent_core.core.child_session import run_child_session
    from openagent_core.runtime import execution_scope

    user = PrincipalRef('issuer', 'tenant', 'user')
    context = ExecutionContext(user, user, user, 'ses_parent', 'agent', (user,))

    class DB:
        async def get_session(self, _sid): return {'client_id': 'owner'}
        async def upsert_session(self, _sid, **_kwargs): pass

    async def release(*_args, **_kwargs): pass

    async def child(status, output):
        async def spawn(request, _context, *, deferred):
            return RunRecord(request.run_id, request.session_id, 'tenant', status, 'digest', output)
        from pathlib import Path
        from openagent_core import RuntimeSettings
        runtime = SimpleNamespace(spawn=spawn, settings=RuntimeSettings('agent', Path('/unused/runtime.db')))
        with execution_scope(runtime, context, 'parent-run'):
            return await run_child_session(agent=SimpleNamespace(name='QA', model=None, release_session=release), db=DB(),
                parent_session_id='ses_parent', origin='delegation', origin_ref={}, title='Child', prompt='work',
                owner_client_id='owner')

    failed = asyncio.run(child('failed', {'error_type': 'X', 'error_code': 'quota', 'error_public': 'No credit left.'}))
    assert (failed.failed, failed.status, failed.error) == (True, 'failed', 'failed: No credit left.')
    cancelled = asyncio.run(child('cancelled', None))
    assert (cancelled.failed, cancelled.status, cancelled.error) == (True, 'cancelled', 'cancelled')
    done = asyncio.run(child('success', 'answer'))
    assert (done.failed, done.status, done.text) == (False, None, 'answer')
