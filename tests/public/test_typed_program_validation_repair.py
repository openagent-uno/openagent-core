"""Regression coverage for typed program admission, pinning, guards and retries."""
import copy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from openagent_core import CapabilityCatalog, ExecutionContext, FunctionSource, PrincipalRef
from openagent_core import RunRequest, Runtime, RuntimeServices, RuntimeSettings, ToolDefinition
from openagent_core.engine import AgentExecutor
from openagent_core.operations import CompleteOperation, ToolStep, WaitStep
from openagent_core.programs import (PROGRAM_INPUT_KEY, ProgramBudget, ProgramCapabilities, ProgramCapability,
                                     ProgramError, TypedPrograms)
from openagent_storage_sqlite import SqliteRuntimeStore


ID_SCHEMA = {'type': 'object', 'additionalProperties': False,
             'properties': {'id': {'type': 'string', 'default': 'record-a'}, 'filter': {'type': 'object'}}}


def capabilities(**overrides):
    write = dict(name='records.write', source_id='records', tool_name='write', input_schema=ID_SCHEMA,
                 effect='write', scopes=('records.write',), bound_arguments=('tenant',),
                 outcomes=('busy', 'failed'), retryable_outcomes=('busy', 'failed'), timeout_seconds=30)
    write.update(overrides)
    return ProgramCapabilities((
        ProgramCapability('records.read', 'records', 'read', ID_SCHEMA, scopes=('records.read',)),
        ProgramCapability(**write),
    ))


SCOPES = ('records.read', 'records.write')
BINDINGS = {'tenant': 'tenant-a'}
READ = {'id': 'check', 'do': 'call', 'capability': 'records.read', 'args': {'id': 'record-a'}}
WRITE = {'id': 'apply', 'do': 'call', 'capability': 'records.write', 'args': {'id': 'record-a'}}
POST = {'capability': 'records.read', 'args': {'id': 'record-a'}, 'expect': {'path': 'state', 'op': 'eq', 'value': 'done'}}


def program(*steps, postcondition=None):
    return {'objective': 'Finish the record', 'steps': list(steps), 'postcondition': postcondition}


def state(inputs, results=None):
    return SimpleNamespace(inputs=inputs, results=dict(results or {}), origin_run_id='run-origin')


def report(step):
    assert isinstance(step, CompleteOperation), step
    return json.loads(step.output)


def request(envelope_or_text):
    text = envelope_or_text if isinstance(envelope_or_text, str) else json.dumps({PROGRAM_INPUT_KEY: envelope_or_text})
    return SimpleNamespace(input=text, run_id='run-a')


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        self.raw = {'api': 1, 'program': program(WRITE), 'scopes': list(SCOPES), 'bindings': dict(BINDINGS)}

    def test_run_input_cannot_grant_itself_scopes_or_bindings(self):
        programs = TypedPrograms(capabilities())
        pinned = programs.envelope(program(WRITE), scopes=SCOPES, bindings=BINDINGS)
        for envelope in (self.raw, pinned):
            with self.assertRaises(PermissionError):
                programs.select(request(envelope), None)
        with self.assertRaises(PermissionError):
            programs.select(request(programs.request_input(pinned)), None)

    def test_ordinary_input_is_never_selected(self):
        programs = TypedPrograms(capabilities(), admit=lambda *_: True)
        for text in ('hello', '{"other": 1}', json.dumps({PROGRAM_INPUT_KEY: self.raw, 'more': 1}), '[1]'):
            self.assertIsNone(programs.select(request(text), None))

    def test_only_an_exact_true_decision_admits(self):
        seen = []

        def admit(request, context, envelope):
            seen.append(envelope)
            return set(envelope['scopes']) <= set(context.scopes)

        programs = TypedPrograms(capabilities(), admit=admit)
        text = programs.request_input(programs.envelope(program(WRITE), scopes=SCOPES, bindings=BINDINGS))
        with self.assertRaises(PermissionError):
            programs.select(request(text), SimpleNamespace(scopes=('records.read',)))
        invocation = programs.select(request(text), SimpleNamespace(scopes=SCOPES))
        self.assertEqual(invocation.inputs, seen[-1])
        self.assertEqual(sorted(invocation.inputs['contracts']), ['records.write'])
        for truthy in (1, 'yes', object()):
            with self.assertRaises(PermissionError):
                TypedPrograms(capabilities(), admit=lambda *_, value=truthy: value).select(request(text), None)

    def test_an_admitted_unpinned_envelope_still_dispatches_nothing(self):
        programs = TypedPrograms(capabilities(), admit=lambda *_: True)
        invocation = programs.select(request(self.raw), None)
        self.assertNotIn('contracts', invocation.inputs)
        self.assertEqual(report(programs._next_step(state(invocation.inputs)))['code'], 'program_migration_required')


class RuntimeAdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def runtime(self, programs, calls):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        path = Path(temporary.name)

        class Policy:
            async def authorize(self, context, action, resource, *, audience=()):
                return True

        async def write(args, context):
            calls.append(args)
            return {'ok': True}

        catalog = CapabilityCatalog(Policy())
        source = FunctionSource((ToolDefinition('write', 'write', {}),), {'write': write})
        catalog.register('records', source, source, target_label='Records')
        model = AsyncMock(side_effect=RuntimeError('no model in this test'))
        agent = SimpleNamespace(config={}, capability_pool=None, initialize=AsyncMock(), shutdown=AsyncMock(),
                                run=model, execute=model)
        executor = AgentExecutor(agent, operations=(programs.operation,), resolve_operation=programs.select)
        services = RuntimeServices(SqliteRuntimeStore(path / 'runtime.db'), executor, Policy(), catalog)
        runtime = Runtime(RuntimeSettings('agent-a', path), services, modules=(executor,))
        await runtime.start()
        self.addAsyncCleanup(runtime.close)
        return runtime

    async def submit(self, runtime, text, scopes=()):
        principal = PrincipalRef('host-a', 'tenant-a', 'operator-a')
        context = ExecutionContext(principal, principal, principal, 'session-a', 'agent-a', (principal,), scopes)
        try:
            await runtime.submit(RunRequest('run-a', 'session-a', 'run-a', text), context)
            return await runtime.wait('run-a', context)
        except Exception as error:  # a refused admission may surface at submit or at wait
            return SimpleNamespace(status='refused', output=repr(error))

    async def test_normal_chat_cannot_opt_into_admitted_execution(self):
        calls = []
        programs = TypedPrograms(capabilities())
        runtime = await self.runtime(programs, calls)
        text = programs.request_input(programs.envelope(program(WRITE), scopes=SCOPES, bindings=BINDINGS))
        result = await self.submit(runtime, text, scopes=SCOPES)
        self.assertNotEqual(result.status, 'success')
        self.assertEqual(calls, [])

    async def test_a_host_admitted_program_runs_through_the_runtime(self):
        calls = []
        programs = TypedPrograms(
            capabilities(), admit=lambda request, context, envelope: set(envelope['scopes']) <= set(context.scopes))
        runtime = await self.runtime(programs, calls)
        text = programs.request_input(programs.envelope(program(WRITE), scopes=SCOPES, bindings=BINDINGS))
        result = await self.submit(runtime, text, scopes=SCOPES)
        self.assertEqual(result.status, 'success', result.output)
        self.assertEqual(json.loads(result.output)['status'], 'unverified')
        self.assertEqual(calls, [{'id': 'record-a', 'tenant': 'tenant-a'}])


class PinningTests(unittest.TestCase):
    def envelope(self, programs=None, **options):
        programs = programs or TypedPrograms(capabilities())
        return programs.envelope(program(WRITE, postcondition=POST), scopes=SCOPES, bindings=BINDINGS, **options)

    def test_admission_pins_the_whole_registered_contract(self):
        envelope = self.envelope()
        self.assertEqual(sorted(envelope['contracts']), ['records.read', 'records.write'])
        self.assertEqual(envelope['contracts']['records.write'], {
            'name': 'records.write', 'source_id': 'records', 'tool_name': 'write', 'input_schema': ID_SCHEMA,
            'effect': 'write', 'idempotent': False, 'scopes': ['records.write'], 'revision': '1',
            'outcomes': ['busy', 'failed'], 'retryable_outcomes': ['busy', 'failed'],
            'idempotency_argument': None, 'bound_arguments': ['tenant'], 'timeout_seconds': 30.0,
        })
        programs = TypedPrograms(capabilities())
        self.assertEqual(programs._envelope(envelope), envelope)
        self.assertEqual(programs._envelope(json.loads(json.dumps(envelope)), trusted=False), envelope)

    def test_a_decision_budget_pins_every_capability_a_revision_may_name(self):
        programs = TypedPrograms(capabilities(), max_budget=ProgramBudget(decisions=1))
        narrow = programs.envelope(program(READ), scopes=SCOPES, bindings=BINDINGS)
        wide = programs.envelope(program(READ), scopes=SCOPES, bindings=BINDINGS, budget={'decisions': 1})
        self.assertEqual(sorted(narrow['contracts']), ['records.read'])
        self.assertEqual(sorted(wide['contracts']), ['records.read', 'records.write'])
        with self.assertRaises(ProgramError) as raised:
            programs.revision([WRITE], narrow)
        self.assertEqual(raised.exception.code, 'unknown_capability')
        self.assertEqual(programs.revision([WRITE], wide)[0]['capability'], 'records.write')

    def test_any_contract_difference_blocks_before_dispatch(self):
        envelope = self.envelope()
        changes = {
            'execution binding': dict(tool_name='write_v2'),
            'source': dict(source_id='records-b'),
            'argument schema': dict(input_schema={**ID_SCHEMA, 'required': ['id']}),
            'argument default': dict(input_schema={**ID_SCHEMA, 'properties': {
                **ID_SCHEMA['properties'], 'id': {'type': 'string', 'default': 'record-b'}}}),
            'bound authorization arguments': dict(bound_arguments=()),
            'revision': dict(revision='2'),
            'idempotency key field': dict(idempotency_argument='request_key'),
            'replay policy': dict(idempotent=True, idempotency_argument='request_key'),
            'retryable outcomes': dict(retryable_outcomes=('busy',)),
            'effect': dict(effect='read'),
            'scope': dict(scopes=()),
            'timeout': dict(timeout_seconds=31),
        }
        for label, change in changes.items():
            with self.subTest(label):
                later = TypedPrograms(capabilities(**change))
                self.assertEqual(report(later._next_step(state(envelope))) | {'steps': 0}, {
                    'api': 1, 'status': 'blocked', 'code': 'capability_contract_changed', 'step': None,
                    'reason': 'records.write', 'objective': None, 'steps': 0, 'decisions': 0,
                    'failures': [], 'last': None})
                self.assertEqual(later.status(envelope)['state'], 'blocked')
                self.assertEqual(later.status(envelope)['code'], 'capability_contract_changed')
                with self.assertRaises(ProgramError):
                    later.simulate(envelope, lambda *_: {'ok': True})
                # The selector stays pure across the restart and hands the stored inputs on unchanged.
                later.admit = lambda *_: True
                self.assertEqual(later.select(request(envelope), None).inputs, envelope)

    def test_an_unchanged_registry_continues_and_a_live_change_is_seen_before_the_next_stage(self):
        programs = TypedPrograms(capabilities())
        envelope = self.envelope(programs)
        step = programs._next_step(state(envelope))
        self.assertIsInstance(step, ToolStep)
        self.assertEqual((step.source_id, step.tool_name, step.idempotent, step.timeout_seconds),
                         ('records', 'write', False, 30))
        self.assertEqual(step.args, {'id': 'record-a', 'tenant': 'tenant-a'})
        programs.capabilities = capabilities(timeout_seconds=5)
        self.assertEqual(report(programs._next_step(state(envelope)))['code'], 'capability_contract_changed')

    def test_a_removed_capability_blocks(self):
        envelope = self.envelope()
        later = TypedPrograms(ProgramCapabilities((ProgramCapability('records.read', 'records', 'read', ID_SCHEMA,
                                                                     scopes=('records.read',)),)))
        self.assertEqual(report(later._next_step(state(envelope)))['code'], 'capability_contract_changed')

    def test_a_stored_envelope_cannot_drop_or_forge_pins(self):
        programs = TypedPrograms(capabilities())
        envelope = self.envelope(programs)
        partial = copy.deepcopy(envelope)
        del partial['contracts']['records.write']
        self.assertEqual(report(programs._next_step(state(partial)))['status'], 'blocked')
        forged = copy.deepcopy(envelope)
        forged['contracts']['records.write']['timeout_seconds'] = 3600
        self.assertEqual(report(programs._next_step(state(forged)))['code'], 'capability_contract_changed')

    def test_old_and_other_version_envelopes_alert_for_migration(self):
        programs = TypedPrograms(capabilities())
        envelope = self.envelope(programs)
        old = {key: value for key, value in envelope.items() if key != 'contracts'}
        other = {**envelope, 'api': 2}
        for stored in (old, other):
            with self.subTest(api=stored['api']):
                blocked = report(programs._next_step(state(stored, {'apply': {'ok': True}})))
                self.assertEqual((blocked['status'], blocked['code'], blocked['reason']),
                                 ('blocked', 'program_migration_required', 'migration_required'))
                status = programs.status(stored)
                self.assertEqual((status['state'], status['code'], status['objective']),
                                 ('migration_required', 'program_migration_required', 'Finish the record'))
                with self.assertRaises(ProgramError) as raised:
                    programs.trace(stored, {})
                self.assertEqual(raised.exception.code, 'migration_required')
        # Trusted host code migrates an old envelope by admitting it again.
        self.assertEqual(programs._envelope(old), envelope)
        self.assertEqual(json.loads(programs.request_input(old))[PROGRAM_INPUT_KEY], envelope)
        with self.assertRaises(ProgramError) as raised:
            programs.request_input(other)
        self.assertEqual(raised.exception.code, 'migration_required')

    def test_ordinary_json_data_keeps_its_reference_syntax(self):
        programs = TypedPrograms(capabilities())
        schema_like = {'$ref': '#/definitions/record', 'title': 'two keys are plain data'}
        operators = {'$gt': 5, 'nested': [{'$in': ['a']}]}
        envelope = programs.envelope(
            program({**READ, 'args': {'filter': {'schema': schema_like, 'query': operators,
                                                 'from': {'$input': 'source.filter'}}}}),
            parameters={'source': {'filter': {'$ref': 'kept.as.data'}}}, scopes=SCOPES)
        step = programs._next_step(state(json.loads(json.dumps(envelope))))
        self.assertEqual(step.args['filter'], {'schema': schema_like, 'query': operators,
                                               'from': {'$ref': 'kept.as.data'}})


class ReferenceTests(unittest.TestCase):
    def rejected(self, *steps, postcondition=None, parameters=None):
        with self.assertRaises(ProgramError) as raised:
            TypedPrograms(capabilities()).envelope(program(*steps, postcondition=postcondition),
                                                   parameters=parameters, scopes=SCOPES, bindings=BINDINGS)
        return raised.exception.code

    def test_only_resolvable_references_are_admitted(self):
        use = lambda target, kind='$ref': {**WRITE, 'args': {'id': {kind: target}}}
        self.assertEqual(self.rejected(use('check.id'), READ), 'invalid_reference')              # forward
        self.assertEqual(self.rejected(use('nowhere.id')), 'invalid_reference')                  # unknown
        self.assertEqual(self.rejected({**READ, 'args': {'id': {'$ref': 'check.id'}}}), 'invalid_reference')  # itself
        self.assertEqual(self.rejected(READ, use('check..id')), 'invalid_reference')
        self.assertEqual(self.rejected(READ, use('check.')), 'invalid_reference')
        self.assertEqual(self.rejected(READ, use(7)), 'invalid_reference')
        self.assertEqual(self.rejected(use('record', '$input')), 'invalid_reference')            # undeclared parameter
        self.assertEqual(self.rejected(use('record..id', '$input'), parameters={'record': {}}), 'invalid_reference')
        loop = {'id': 'loop', 'do': 'repeat', 'times': 2, 'body': [READ]}
        self.assertEqual(self.rejected(loop, use('check.id')), 'invalid_reference')              # left its repetition
        stop = {'id': 'halt', 'do': 'finish', 'status': 'partial'}
        guard = {'id': 'gate', 'do': 'branch', 'when': {'ref': 'halt.status', 'op': 'exists'}, 'then': [WRITE]}
        self.assertEqual(self.rejected({'id': 'pick', 'do': 'branch', 'when': {'ref': 'pick.taken', 'op': 'exists'}}),
                         'invalid_reference')
        self.assertEqual(self.rejected(READ, {**guard, 'when': {'ref': 'check..x', 'op': 'exists'}}), 'invalid_reference')
        self.assertEqual(self.rejected(READ, {**guard, 'when': {'path': 'a..b', 'op': 'exists'}}), 'invalid_predicate')
        self.assertEqual(self.rejected({'id': 'outer', 'do': 'branch', 'when': {'path': '', 'op': 'absent'},
                                        'then': [stop]}, guard), 'invalid_reference')            # no receipt
        self.assertEqual(self.rejected(WRITE, postcondition={**POST, 'args': {'id': {'$ref': 'later.id'}}}),
                         'invalid_reference')

    def test_control_predicates_reject_subject_paths_before_dispatch(self):
        programs = TypedPrograms(capabilities())
        literal = {'path': 'check.count', 'op': 'ge', 'value': 1}
        reference = {'ref': 'check.count', 'op': 'ge', 'value': 1}
        branch = {'id': 'gate', 'do': 'branch', 'when': reference, 'then': [WRITE]}
        loop = {'id': 'loop', 'do': 'repeat', 'times': 2, 'body': [READ], 'until': reference}
        for predicate in (literal, {'all': [reference, {'any': [{'not': literal}]}]}):
            cases = (
                (program(READ, {**branch, 'when': predicate}), 'steps[1].when'),
                (program({**loop, 'until': predicate}), 'steps[0].until'),
            )
            for plan, path in cases:
                with self.subTest(path=path, predicate=predicate), self.assertRaises(ProgramError) as rejected:
                    programs.envelope(plan, scopes=SCOPES, bindings=BINDINGS)
                self.assertEqual(rejected.exception.code, 'invalid_guard_path')
                self.assertTrue(rejected.exception.path.startswith(path))
                self.assertIn('Use "ref" with an earlier node', str(rejected.exception))

        # A previously admitted envelope with an invalid path must not dispatch a later call on restart.
        envelope = programs.envelope(program(READ, branch), scopes=SCOPES, bindings=BINDINGS)
        envelope['program']['steps'][1]['when'] = literal
        step = programs._next_step(state(envelope, {'check': {'ok': True, 'count': 2}}))
        self.assertIsInstance(step, CompleteOperation)
        self.assertEqual(json.loads(step.output)['reason'], 'invalid_guard_path')

    def test_supported_references_still_compile(self):
        programs = TypedPrograms(capabilities(), max_budget=ProgramBudget(steps=64))
        envelope = programs.envelope(program(
            READ,
            {'id': 'loop', 'do': 'repeat', 'times': 2, 'until': {'ref': 'probe.state', 'op': 'eq', 'value': 'done'},
             'body': [{**READ, 'id': 'probe', 'args': {'id': {'$ref': 'check.id'}}},
                      {'id': 'again', 'do': 'branch', 'when': {'ref': 'loop.iterations', 'op': 'exists'}}]},
            {**WRITE, 'args': {'id': {'$input': 'record.id'}}, 'expect': {'path': 'id', 'op': 'eq', 'value': {'$ref': 'check.id'}},
             'on': {'busy': [{**READ, 'id': 'look', 'args': {'id': {'$ref': 'apply.id'}}}]}},
            {'id': 'after', 'do': 'branch', 'when': {'ref': 'loop.iterations', 'op': 'ge', 'value': 1},
             'then': [{'id': 'end', 'do': 'finish', 'status': 'done'}]},
            postcondition={**POST, 'args': {'id': {'$ref': 'apply.id'}}}),
            parameters={'record': {'id': 'record-a'}}, scopes=SCOPES, bindings=BINDINGS)
        self.assertEqual(programs._envelope(envelope), envelope)
        with self.assertRaises(ProgramError) as raised:
            programs.revision([{**READ, 'id': 'extra', 'args': {'id': {'$ref': 'end.status'}}}], envelope)
        self.assertEqual(raised.exception.code, 'invalid_reference')
        self.assertEqual(len(programs.revision(
            [{**READ, 'id': 'extra', 'args': {'id': {'$ref': 'apply.id'}}},
             {**READ, 'id': 'extra2', 'args': {'id': {'$ref': 'extra.id'}}}], envelope)), 2)


class GuardTests(unittest.TestCase):
    def run_program(self, when, receipt, *, parameters=None):
        programs = TypedPrograms(capabilities())
        envelope = programs.envelope(program(
            READ, {'id': 'gate', 'do': 'branch', 'when': when, 'then': [WRITE],
                   'else': [{**WRITE, 'id': 'other'}]}),
            parameters=parameters, scopes=SCOPES, bindings=BINDINGS)
        writes = []

        def oracle(capability, arguments, key):
            if capability == 'records.write':
                writes.append(key)
                return {'ok': True}
            return receipt

        return programs.simulate(envelope, oracle)['report'], writes

    def test_unresolved_evidence_never_reaches_a_write(self):
        missing = {'ref': 'check.archived', 'op': 'truthy'}
        unknown = [
            missing,
            {'not': missing},
            {'not': {'not': missing}},
            {'all': [{'ref': 'check.id', 'op': 'exists'}, {'not': missing}]},
            {'any': [{'ref': 'check.id', 'op': 'absent'}, {'not': missing}]},
            {'ref': 'check.archived', 'op': 'falsy'},
            {'ref': 'check.archived', 'op': 'ne', 'value': True},
            {'not': {'ref': 'check.archived', 'op': 'eq', 'value': True}},
            {'ref': 'check.id', 'op': 'ne', 'value': {'$ref': 'check.previous'}},
            {'not': {'ref': 'check.id', 'op': 'eq', 'value': {'$input': 'record.missing'}}},
            {'not': {'ref': 'check.id', 'op': 'gt', 'value': 3}},
            {'not': {'ref': 'check.count', 'op': 'in', 'value': 3}},
            {'not': {'ref': 'check.count', 'op': 'contains', 'value': 3}},
        ]
        for when in unknown:
            with self.subTest(when=when):
                result, writes = self.run_program(when, {'id': 'record-a', 'count': 2}, parameters={'record': {}})
                self.assertEqual((result['status'], result['code'], result['step']),
                                 ('blocked', 'guard_unresolved', 'gate'))
                self.assertEqual(writes, [])

    def test_definite_evidence_and_explicit_absence_still_decide(self):
        receipt = {'id': 'record-a', 'count': 2, 'archived': False, 'tags': ['a']}
        cases = [
            ({'ref': 'check.archived', 'op': 'absent'}, 'other'),
            ({'ref': 'check.missing', 'op': 'absent'}, 'apply'),
            ({'not': {'ref': 'check.missing', 'op': 'exists'}}, 'apply'),
            ({'ref': 'check.missing', 'op': 'exists'}, 'other'),
            ({'not': {'ref': 'check.archived', 'op': 'truthy'}}, 'apply'),
            ({'ref': 'check.archived', 'op': 'falsy'}, 'apply'),
            ({'ref': 'check.count', 'op': 'gt', 'value': 5}, 'other'),
            ({'ref': 'check.count', 'op': 'eq', 'value': '2'}, 'other'),
            ({'ref': 'check.tags', 'op': 'contains', 'value': 'a'}, 'apply'),
            ({'all': [{'ref': 'check.count', 'op': 'gt', 'value': 5}, {'ref': 'check.missing', 'op': 'truthy'}]}, 'other'),
            ({'any': [{'ref': 'check.count', 'op': 'lt', 'value': 5}, {'ref': 'check.missing', 'op': 'truthy'}]}, 'apply'),
        ]
        for when, expected in cases:
            with self.subTest(when=when):
                result, writes = self.run_program(when, receipt)
                self.assertEqual((result['status'], writes), ('unverified', [expected]))

    def test_an_unresolved_repetition_guard_stops_before_the_next_write(self):
        programs = TypedPrograms(capabilities())
        envelope = programs.envelope(program(
            {'id': 'loop', 'do': 'repeat', 'times': 3, 'until': {'not': {'ref': 'apply.pending', 'op': 'truthy'}},
             'body': [WRITE]}), scopes=SCOPES, bindings=BINDINGS)
        writes = []
        result = programs.simulate(envelope, lambda name, args, key: writes.append(key) or {'ok': True})['report']
        self.assertEqual((result['status'], result['code'], result['step']), ('blocked', 'guard_unresolved', 'loop:1'))
        self.assertEqual(writes, ['loop:1.apply'])

    def test_an_unresolved_expectation_is_reported_apart_from_an_unmet_one(self):
        programs = TypedPrograms(capabilities())

        def outcome(expect, receipt, post=None):
            envelope = programs.envelope(program({**WRITE, 'expect': expect}, postcondition=post),
                                         scopes=SCOPES, bindings=BINDINGS)
            return programs.simulate(envelope, lambda *_: receipt)['report']

        unresolved = outcome({'not': {'path': 'error', 'op': 'truthy'}}, {'ok': True})
        self.assertEqual((unresolved['status'], unresolved['code']), ('blocked', 'expectation_unresolved'))
        unmet = outcome({'not': {'path': 'error', 'op': 'truthy'}}, {'ok': True, 'error': 'x'})
        self.assertEqual((unmet['status'], unmet['code']), ('blocked', 'expectation_unmet'))
        self.assertEqual(outcome({'path': 'error', 'op': 'absent'}, {'ok': True})['status'], 'unverified')
        post = {**POST, 'expect': {'not': {'path': 'state', 'op': 'eq', 'value': 'failed'}}}
        partial = outcome({'path': 'ok', 'op': 'truthy'}, {'ok': True}, post)
        self.assertEqual((partial['status'], partial['code'], partial['reason']),
                         ('partial', 'postcondition_unmet', 'expectation_unresolved'))


class WaitTests(unittest.TestCase):
    def setUp(self):
        self.programs = TypedPrograms(capabilities())
        self.envelope = self.programs.envelope(program(
            {'id': 'ready', 'do': 'wait', 'capability': 'records.read', 'args': {'id': 'record-a'},
             'until': {'path': 'ready', 'op': 'eq', 'value': True}}, WRITE), scopes=SCOPES, bindings=BINDINGS)

    def test_a_failed_receipt_never_satisfies_a_wait(self):
        step = self.programs._next_step(state(self.envelope))
        self.assertIsInstance(step, WaitStep)
        self.assertTrue(step.until({'structuredContent': {'ready': True}}))
        self.assertTrue(step.until({'ok': True, 'ready': True}))
        for failed in ({'ok': False, 'ready': True}, {'structuredContent': {'ok': False, 'ready': True}},
                       {'isError': True, 'ready': True}, {'ok': False, 'code': 'busy', 'ready': True},
                       {'content': [{'type': 'text', 'text': '{"ok": false, "ready": true}'}]},
                       {'ready': False}, {'ready': 1}, {}):
            self.assertFalse(step.until(failed), failed)

    def test_a_checkpointed_failed_wait_does_not_release_the_write(self):
        blocked = report(self.programs._next_step(state(self.envelope, {'ready': {'ok': False, 'ready': True}})))
        self.assertEqual((blocked['status'], blocked['code'], blocked['step']), ('blocked', 'wait_unsatisfied', 'ready'))
        self.assertIsInstance(self.programs._next_step(state(self.envelope, {'ready': {'ready': True}})), ToolStep)
        writes = []

        def oracle(capability, arguments, key):
            writes.append(capability)
            return {'ok': False, 'ready': True}

        self.assertEqual(self.programs.simulate(self.envelope, oracle)['report']['code'], 'wait_unsatisfied')
        self.assertEqual(writes, ['records.read'])


class RetryTests(unittest.TestCase):
    def attempts(self, receipt, **capability):
        programs = TypedPrograms(capabilities(**capability))
        envelope = programs.envelope(program({**WRITE, 'retry': {'on': ['busy', 'failed'], 'attempts': 3}}),
                                     scopes=SCOPES, bindings=BINDINGS)
        keys = []

        def oracle(name, arguments, key):
            keys.append(key)
            return receipt if len(keys) == 1 else {'ok': True}

        return keys, programs.simulate(envelope, oracle)['report']

    def test_a_write_is_retried_only_on_a_positive_statement_of_no_effect(self):
        keys, result = self.attempts({'ok': False, 'code': 'busy', 'effects': 'none'})
        self.assertEqual((keys, result['status']), (['apply', 'apply.a2'], 'unverified'))
        keys, result = self.attempts({'structuredContent': {'ok': False, 'code': 'busy', 'effects': 'none'}})
        self.assertEqual(keys, ['apply', 'apply.a2'])

    def test_unspecified_or_incomplete_attestation_is_never_retried(self):
        incomplete = [
            {'ok': False, 'code': 'busy'},                                  # effects unspecified
            {'ok': False, 'code': 'busy', 'effects': None},
            {'ok': False, 'code': 'busy', 'effects': 'unknown'},
            {'ok': False, 'code': 'busy', 'effects': 'partial'},
            {'ok': False, 'code': 'busy', 'effects': ['none']},
            {'ok': False, 'code': 'busy', 'effects': False},
            {'ok': False, 'effects': 'none'},                               # untyped failure read as "failed"
            {'ok': False, 'code': 'BUSY!', 'effects': 'none'},
            {'isError': True, 'code': 'busy', 'effects': 'none'},           # transport error, no typed failure
            {'ok': False, 'isError': True, 'code': 'busy', 'effects': 'none'},
            {'ok': 0, 'isError': True, 'code': 'busy', 'effects': 'none'},
        ]
        for receipt in incomplete:
            for replay in (dict(), dict(idempotent=True, idempotency_argument='request_key')):
                with self.subTest(receipt=receipt, replay=replay):
                    keys, result = self.attempts(receipt, **replay)
                    self.assertEqual(keys, ['apply'])
                    self.assertEqual(result['status'], 'blocked')

    def test_a_retry_wait_must_also_be_satisfied(self):
        programs = TypedPrograms(capabilities())
        hold = {'capability': 'records.read', 'args': {'id': 'record-a'}, 'until': {'path': 'ready', 'op': 'truthy'}}
        envelope = programs.envelope(program({**WRITE, 'retry': {'on': ['busy'], 'attempts': 2, 'wait': hold}}),
                                     scopes=SCOPES, bindings=BINDINGS)
        first = {'apply': {'ok': False, 'code': 'busy', 'effects': 'none'}}
        self.assertIsInstance(programs._next_step(state(envelope, first)), WaitStep)
        blocked = report(programs._next_step(state(envelope, {**first, 'apply.h1': {'ok': False, 'ready': True}})))
        self.assertEqual((blocked['code'], blocked['step']), ('wait_unsatisfied', 'apply.h1'))
        again = programs._next_step(state(envelope, {**first, 'apply.h1': {'ready': True}}))
        self.assertEqual((type(again), again.key), (ToolStep, 'apply.a2'))


class FinishedProgramTests(unittest.TestCase):
    def test_a_complete_program_compiles_simulates_and_projects_status(self):
        programs = TypedPrograms(capabilities(idempotent=True, idempotency_argument='request_key'),
                                 max_budget=ProgramBudget(decisions=1, steps=32))
        envelope = programs.envelope(program(
            READ,
            {'id': 'gate', 'do': 'branch', 'when': {'ref': 'check.state', 'op': 'eq', 'value': 'done'},
             'then': [{'id': 'already', 'do': 'finish', 'status': 'done'}]},
            {**WRITE, 'args': {'id': {'$input': 'record'}}, 'expect': {'path': 'accepted', 'op': 'truthy'},
             'retry': {'on': ['busy'], 'attempts': 2}},
            {'id': 'settled', 'do': 'wait', 'capability': 'records.read', 'args': {'id': {'$ref': 'check.id'}},
             'until': {'path': 'state', 'op': 'in', 'value': ['done', 'failed']}},
            {'id': 'end', 'do': 'finish', 'status': 'done'},
            postcondition=POST), parameters={'record': 'record-a'}, scopes=SCOPES, bindings=BINDINGS,
            budget={'decisions': 1, 'steps': 32}, effect_scope='objective-a')
        self.assertEqual(programs._envelope(envelope), envelope)
        self.assertEqual(json.loads(programs.request_input(envelope))[PROGRAM_INPUT_KEY], envelope)
        reads = iter([{'id': 'record-a', 'state': 'open'}, {'state': 'done'}, {'state': 'done'}])
        writes = iter([{'ok': False, 'code': 'busy', 'effects': 'none'}, {'ok': True, 'accepted': True}])
        result = programs.simulate(envelope, lambda name, args, key: next(reads if name == 'records.read' else writes))
        self.assertEqual((result['report']['status'], result['report']['code']), ('achieved', None))
        self.assertEqual([entry['key'] for entry in result['trace']],
                         ['check', 'apply', 'apply.a2', 'settled', 'postcondition'])
        results = {entry['key']: entry['receipt'] for entry in result['trace']}
        self.assertEqual(programs.trace(envelope, results)['report']['status'], 'achieved')
        self.assertEqual(programs.status(envelope)['state'], 'observing')
        first = programs._next_step(state(envelope, {'check': results['check']}))
        second = programs._next_step(state(envelope, {'check': results['check'], 'apply': results['apply']}))
        self.assertEqual((first.key, second.key, first.idempotent), ('apply', 'apply.a2', True))
        self.assertNotEqual(first.args['request_key'], second.args['request_key'])
        done = programs.simulate(envelope, lambda *_: {'id': 'record-a', 'state': 'done'})
        self.assertEqual(done['report']['status'], 'achieved')


if __name__ == '__main__':
    unittest.main()
