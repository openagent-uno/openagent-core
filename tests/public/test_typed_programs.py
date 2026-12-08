import asyncio
from dataclasses import replace
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType, SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from openagent_core import CapabilityCatalog, ExecutionContext, FunctionSource, PrincipalRef
from openagent_core import RunRequest, Runtime, RuntimeServices, RuntimeSettings, ToolDefinition
from openagent_core.durable_operations import DurableOperationRunner, OperationGrant
from openagent_core.engine import AgentExecutor
from openagent_core.operations import CompleteOperation, CompletionStep, ToolStep, WaitStep
from openagent_core.programs import (PROGRAM_INPUT_KEY, ProgramBudget, ProgramCapabilities, ProgramCapability,
                                     ProgramError, ProgramSettlement, TypedPrograms, receipt_of)
from openagent_storage_sqlite import SqliteRuntimeStore


SHELF = {'type': 'object', 'additionalProperties': False, 'required': ['shelf'],
         'properties': {'shelf': {'type': 'string', 'maxLength': 20}}}
MOVE = {'type': 'object', 'additionalProperties': False, 'required': ['shelf', 'quantity'],
        'properties': {'shelf': {'type': 'string', 'maxLength': 20},
                       'quantity': {'type': 'integer', 'minimum': 1, 'maximum': 64}}}
JOB = {'type': 'object', 'additionalProperties': False, 'properties': {}}
SCOPES = ('records.read', 'records.take', 'records.put')
SETTLEMENT = ProgramSettlement(
    capability='job.read', argument='job', receipt_path='job.id', state_path='data.phase',
    success=('completed',), failure=('replaced',), timeout_seconds=30, interval_seconds=.1)


def registry():
    return ProgramCapabilities((
        ProgramCapability('shelf.read', 'records', 'read_shelf', SHELF, scopes=('records.read',),
                          outcomes=('shelf_unknown',)),
        ProgramCapability('job.read', 'records', 'read_job', JOB, scopes=('records.read',)),
        ProgramCapability('shelf.take', 'records', 'take', MOVE, effect='write', idempotent=True,
                          scopes=('records.take',), idempotency_argument='effect', bound_arguments=('ledger',),
                          outcomes=('busy', 'shelf_empty', 'shelf_locked'), retryable_outcomes=('busy',)),
        ProgramCapability('shelf.put', 'records', 'put', MOVE, effect='write', idempotent=True,
                          scopes=('records.put',), idempotency_argument='effect', bound_arguments=('ledger',),
                          outcomes=('shelf_full',)),
        ProgramCapability('note.write', 'records', 'note', SHELF, effect='write', scopes=('records.note',)),
    ))


def settlement_registry(settlement=SETTLEMENT):
    items = []
    for capability in registry():
        if capability.name == 'shelf.take':
            capability = replace(capability, settlement=settlement)
        elif capability.name == 'job.read':
            capability = replace(capability, input_schema={
                'type': 'object', 'required': ['job'], 'additionalProperties': False,
                'properties': {'job': {'type': 'string'}},
            })
        items.append(capability)
    return ProgramCapabilities(items)


class World:
    """A neutral in-memory domain with idempotent writes keyed by the supplied effect."""

    def __init__(self):
        self.shelves = {'a': 3, 'b': 5, 'out': 0}
        self.held = 0
        self.locked = set()
        self.busy = 0
        self.lost_puts = False
        self.job = 'done'
        self.applied = {}
        self.calls = []
        self.tools = {'read_shelf': self.read_shelf, 'read_job': self.read_job, 'take': self.take, 'put': self.put}

    def read_shelf(self, args):
        self.calls.append(('shelf.read', dict(args)))
        if args['shelf'] not in self.shelves:
            return {'ok': False, 'code': 'shelf_unknown', 'effects': 'none'}
        return {'ok': True, 'count': self.shelves[args['shelf']], 'held': self.held}

    def read_job(self, args):
        self.calls.append(('job.read', dict(args)))
        return {'ok': True, 'state': self.job}

    def take(self, args):
        self.calls.append(('shelf.take', dict(args)))
        if args['effect'] in self.applied:
            return self.applied[args['effect']]
        if self.busy:
            self.busy -= 1
            return {'ok': False, 'code': 'busy', 'effects': 'none'}
        if args['shelf'] in self.locked:
            return {'ok': False, 'code': 'shelf_locked', 'effects': 'none'}
        if self.shelves[args['shelf']] < args['quantity']:
            return {'ok': False, 'code': 'shelf_empty', 'effects': 'none'}
        self.shelves[args['shelf']] -= args['quantity']
        self.held += args['quantity']
        self.applied[args['effect']] = {'ok': True, 'taken': args['quantity'], 'ledger': args['ledger']}
        return self.applied[args['effect']]

    def put(self, args):
        self.calls.append(('shelf.put', dict(args)))
        if args['effect'] in self.applied:
            return self.applied[args['effect']]
        if not self.lost_puts:
            self.shelves[args['shelf']] += args['quantity']
            self.held -= args['quantity']
        self.applied[args['effect']] = {'ok': True, 'put': args['quantity']}
        return self.applied[args['effect']]

    def named(self, capability):
        return [args for name, args in self.calls if name == capability]


PROGRAM = {
    'objective': 'Move the requested units to the out shelf',
    'steps': [
        {'id': 'look', 'do': 'call', 'capability': 'shelf.read', 'args': {'shelf': 'a'}},
        {'id': 'take', 'do': 'call', 'capability': 'shelf.take',
         'args': {'shelf': 'a', 'quantity': {'$input': 'quantity'}},
         'on': {'shelf_locked': [
             {'id': 'take_b', 'do': 'call', 'capability': 'shelf.take',
              'args': {'shelf': 'b', 'quantity': {'$input': 'quantity'}}},
         ]}},
        {'id': 'put', 'do': 'call', 'capability': 'shelf.put',
         'args': {'shelf': 'out', 'quantity': {'$input': 'quantity'}}},
    ],
    'postcondition': {'capability': 'shelf.read', 'args': {'shelf': 'out'},
                      'expect': {'path': 'count', 'op': 'ge', 'value': {'$input': 'quantity'}}},
}


COLLECTION_PROGRAM = {
    'objective': 'Take different quantities from the observed shelves',
    'steps': [
        {'id': 'discovery', 'do': 'call', 'capability': 'job.read'},
        {'id': 'each', 'do': 'foreach', 'items': {'$ref': 'discovery.state'}, 'max_items': 2,
         'body': [{'id': 'move', 'do': 'call', 'capability': 'shelf.take',
                   'args': {'shelf': {'$ref': 'each.item.shelf'}, 'quantity': {'$ref': 'each.index'}}}]},
    ],
    'postcondition': {'capability': 'shelf.read', 'args': {'shelf': 'b'},
                      'expect': {'path': 'count', 'op': 'eq', 'value': 3}},
}


SELECTOR_CONTEXT = SimpleNamespace(actor='selector-fixture')


def selector_programs():
    """A narrow selector fixture, apart from the runtime host.

    It admits only the one fixture context object, and only an envelope that
    stays inside the fixture scopes with the fixture ledger binding.
    """
    def admit(request, context, envelope):
        return (context is SELECTOR_CONTEXT and envelope.get('bindings') == {'ledger': 'ledger-a'}
                and set(envelope.get('scopes') or ()) <= set(SCOPES))

    return TypedPrograms(registry(), max_budget=ProgramBudget(decisions=2, steps=64), admit=admit)


def drive(programs, envelope, world, decide=None, results=None):
    """Run the pure selector exactly as the staged engine does, without a runtime."""
    results = {} if results is None else results
    for _ in range(300):
        state = SimpleNamespace(inputs=MappingProxyType(envelope), results=MappingProxyType(dict(results)),
                                origin_run_id='run-a')
        step = programs.operation.next_step(state)
        if isinstance(step, CompleteOperation):
            return json.loads(step.output), results
        if isinstance(step, CompletionStep):
            results[step.key] = decide(step)
            continue
        result = world.tools[step.tool_name](dict(step.args))
        if isinstance(step, WaitStep) and not step.until(result):
            raise AssertionError('The wait predicate did not accept the fixture')
        results[step.key] = result
    raise AssertionError('The program did not conclude')


class TypedProgramTests(unittest.TestCase):
    def setUp(self):
        self.programs = TypedPrograms(registry(), max_budget=ProgramBudget(decisions=2, steps=64))
        self.world = World()

    def envelope(self, program=PROGRAM, *, quantity=2, budget=None, scopes=SCOPES):
        return self.programs.envelope(program, parameters={'quantity': quantity}, scopes=scopes,
                                      budget=budget, bindings={'ledger': 'ledger-a'})

    def settlement_step(self, results, *, settlement=SETTLEMENT, program=PROGRAM):
        programs = TypedPrograms(settlement_registry(settlement))
        envelope = programs.envelope(program, parameters={'quantity': 2}, scopes=SCOPES,
                                     bindings={'ledger': 'ledger-a'})
        state = SimpleNamespace(inputs=envelope, results=results, origin_run_id='run-a')
        return programs.operation.next_step(state)

    def test_finite_settlement_waits_on_the_handle_before_dispatching_the_next_write(self):
        started = {'look': {'ok': True}, 'take': {'ok': True, 'status': 'started', 'job': {'id': 'job-a'}}}
        step = self.settlement_step(started)
        self.assertIsInstance(step, WaitStep)
        self.assertEqual((step.key, step.tool_name, step.args), ('take.settle', 'read_job', {'job': 'job-a'}))
        self.assertFalse(step.until({'ok': True, 'data': {'phase': 'running'}}))
        self.assertFalse(step.until({'ok': True, 'data': {'phase': 'blocked'}}))
        self.assertFalse(step.until({'ok': True, 'data': {}}))
        self.assertFalse(step.until({'ok': False, 'data': {'phase': 'completed'}}))
        terminal = {'ok': True, 'data': {'phase': 'completed'}}
        self.assertTrue(step.until(terminal))
        after = self.settlement_step({**started, step.key: terminal})
        self.assertIsInstance(after, ToolStep)
        self.assertEqual(after.key, 'put')

    def test_terminal_settlement_failure_and_unverified_status_cannot_release_the_next_write(self):
        started = {'look': {'ok': True}, 'take': {'ok': True, 'status': 'started', 'job': {'id': 'job-a'}}}
        step = self.settlement_step(started)
        replaced = {'ok': True, 'data': {'phase': 'replaced'}}
        self.assertTrue(step.until(replaced))
        for receipt, expected in ((replaced, 'settlement_failed'), ({'ok': True}, 'wait_unsatisfied')):
            with self.subTest(receipt=receipt):
                result = self.settlement_step({**started, step.key: receipt})
                self.assertIsInstance(result, CompleteOperation)
                self.assertEqual(json.loads(result.output)['code'], expected)

    def test_an_unconfirmed_start_or_missing_handle_blocks_before_any_settlement_read(self):
        for start, reason in (
                ({'ok': True, 'status': 'started'}, 'settlement_handle_missing'),
                ({'ok': True, 'status': 'started', 'job': {'id': ''}}, 'settlement_handle_missing'),
                ({'status': 'started', 'job': {'id': 'job-a'}}, 'settlement_start_unconfirmed')):
            with self.subTest(start=start):
                step = self.settlement_step({'look': {'ok': True}, 'take': start})
                self.assertIsInstance(step, CompleteOperation)
                self.assertEqual(json.loads(step.output)['code'], reason)

    def test_declared_receipt_selector_skips_a_nonfinite_acknowledgment(self):
        settlement = replace(SETTLEMENT, apply_when=('job.kind', 'finite'))
        started = {'look': {'ok': True},
                   'take': {'ok': True, 'status': 'started', 'job': {'id': 'job-a', 'kind': 'persistent'}}}
        step = self.settlement_step(started, settlement=settlement)
        self.assertIsInstance(step, ToolStep)
        self.assertEqual(step.key, 'put')
        started['take']['job']['kind'] = 'finite'
        self.assertIsInstance(self.settlement_step(started, settlement=settlement), WaitStep)

    def test_finite_settlement_and_an_existing_explicit_wait_preserve_the_start_receipt(self):
        explicit_wait = {'id': 'ready', 'do': 'wait', 'capability': 'job.read',
                         'args': {'job': {'$ref': 'take.job.id'}},
                         'until': {'path': 'data.phase', 'op': 'eq', 'value': 'completed'}}
        program = {**PROGRAM, 'steps': [*PROGRAM['steps'][:2], explicit_wait, PROGRAM['steps'][2]]}
        terminal = {'ok': True, 'data': {'phase': 'completed'}}
        results = {'look': {'ok': True}, 'take': {'ok': True, 'status': 'started', 'job': {'id': 'job-a'}},
                   'take.settle': terminal}
        step = self.settlement_step(results, program=program)
        self.assertIsInstance(step, WaitStep)
        self.assertEqual((step.key, step.args), ('ready', {'job': 'job-a'}))
        self.assertEqual(self.settlement_step({**results, 'ready': terminal}, program=program).key, 'put')

    def test_failed_start_expectation_cannot_bypass_settlement_of_an_accepted_start(self):
        take = {**PROGRAM['steps'][1], 'expect': {'path': 'status', 'op': 'eq', 'value': 'finished'}}
        program = {**PROGRAM, 'steps': [PROGRAM['steps'][0], take, PROGRAM['steps'][2]]}
        results = {'look': {'ok': True}, 'take': {'ok': True, 'status': 'started', 'job': {'id': 'job-a'}}}
        step = self.settlement_step(results, program=program)
        self.assertIsInstance(step, WaitStep)
        terminal = {'ok': True, 'data': {'phase': 'completed'}}
        report = self.settlement_step({**results, step.key: terminal}, program=program)
        self.assertIsInstance(report, CompleteOperation)
        self.assertEqual(json.loads(report.output)['code'], 'expectation_unmet')

    def test_settlement_read_requires_its_own_scope_and_is_pinned(self):
        programs = TypedPrograms(settlement_registry())
        plan = {'objective': 'Take one unit when possible', 'steps': [PROGRAM['steps'][1]]}
        bindings = {'ledger': 'ledger-a'}
        with self.assertRaises(ProgramError) as denied:
            programs.envelope(plan, parameters={'quantity': 1}, scopes=('records.take',), bindings=bindings)
        self.assertEqual(denied.exception.code, 'scope_denied')
        envelope = programs.envelope(plan, parameters={'quantity': 1}, scopes=SCOPES, bindings=bindings)
        self.assertEqual(set(envelope['contracts']), {'shelf.take', 'job.read'})
        self.assertEqual(envelope['contracts']['shelf.take']['settlement']['capability'], 'job.read')
        modified = TypedPrograms(ProgramCapabilities(
            replace(item, revision='2') if item.name == 'job.read' else item for item in settlement_registry()))
        state = SimpleNamespace(inputs=envelope, results={}, origin_run_id='run-a')
        blocked = modified.operation.next_step(state)
        self.assertIsInstance(blocked, CompleteOperation)
        self.assertEqual(json.loads(blocked.output)['code'], 'capability_contract_changed')

    def test_receipt_paths_are_checked_in_each_capability_predicate(self):
        schema = {'type': 'object', 'properties': {
            'data': {'type': 'object', 'additionalProperties': False, 'properties': {
                'location': {'type': 'object', 'additionalProperties': False,
                             'properties': {'column': {'type': 'integer'}}},
                'phase': {'type': 'string'},
            }},
        }}
        self.programs = TypedPrograms(ProgramCapabilities(
            replace(item, output_schema=schema) if item.name == 'job.read' else item for item in registry()))

        read = {'capability': 'job.read'}
        call = {'id': 'read', 'do': 'call', **read}
        take = {'id': 'take', 'do': 'call', 'capability': 'shelf.take', 'args': {'shelf': 'a', 'quantity': 1}}
        base = {'objective': 'Check the job receipt'}

        def plans(predicate):
            yield 'call', {**base, 'steps': [{**call, 'expect': {
                'all': [{'path': 'data.phase', 'op': 'exists'}, {'not': {'any': [predicate]}}],
            }}, take]}
            yield 'wait', {**base, 'steps': [{**read, 'id': 'wait', 'do': 'wait', 'until': predicate}]}
            yield 'retry', {**base, 'steps': [{**take, 'retry': {
                'on': ['busy'], 'wait': {**read, 'until': predicate},
            }}]}
            yield 'postcondition', {**base, 'steps': [take], 'postcondition': {**read, 'expect': predicate}}

        for context, plan in plans({'path': 'data.location.column', 'op': 'eq', 'value': 3}):
            with self.subTest(context=context):
                self.assertIn('job.read', self.envelope(plan)['contracts'])
        for context, plan in plans({'path': 'data.coordinates.column', 'op': 'eq', 'value': 3}):
            with self.subTest(context=context), self.assertRaises(ProgramError) as rejected:
                self.envelope(plan)
            error = rejected.exception
            self.assertEqual(error.code, 'invalid_receipt_path')
            self.assertIn('data.coordinates.column', str(error))
            self.assertIn("'location', 'phase'", str(error))
        self.assertEqual(self.world.calls, [])

        _, valid = next(plans({'path': 'data.location.column', 'op': 'eq', 'value': 3}))
        invalid = self.envelope(valid)
        invalid['program']['steps'][0]['expect']['all'][1]['not']['any'][0]['path'] = 'data.location.row'
        state = SimpleNamespace(inputs=invalid, results={}, origin_run_id='run-a')
        blocked = self.programs.operation.next_step(state)
        self.assertIsInstance(blocked, CompleteOperation)
        self.assertEqual(json.loads(blocked.output)['reason'], 'invalid_receipt_path')

    def test_receipt_schema_is_optional_and_defers_open_and_ambiguous_paths(self):
        closed = {'type': 'object', 'additionalProperties': False, 'properties': {}}
        schemas = {
            'absent': None,
            'open': {'type': 'object', 'properties': {}},
            'pattern': {**closed, 'patternProperties': {'.*': {}}},
            'reference': {'$ref': '#/$defs/receipt', '$defs': {'receipt': closed}},
            'union': {'anyOf': [closed, {'type': 'object', 'properties': {'field': {}}}]},
            'array': {'type': 'array', 'items': closed},
        }
        base = ProgramCapability('job.read', 'records', 'read_job')
        for kind, schema in schemas.items():
            with self.subTest(kind=kind):
                capability = replace(base, output_schema=schema)
                capabilities = ProgramCapabilities((capability,))
                programs = TypedPrograms(capabilities)
                plan = {'objective': 'Check a dynamic job receipt', 'steps': [
                    {'id': 'read', 'do': 'call', 'capability': 'job.read',
                     'expect': {'path': 'field', 'op': 'exists'}},
                ]}
                envelope = programs.envelope(plan)
                contract = envelope['contracts']['job.read']
                description = capabilities.describe()[0]
                if schema is None:
                    self.assertNotIn('output_schema', contract)
                    self.assertNotIn('output_schema', description)
                else:
                    self.assertEqual(contract['output_schema'], schema)
                    self.assertEqual(description['output_schema'], schema)
        changed = TypedPrograms(ProgramCapabilities((replace(base, output_schema=closed),)))
        state = SimpleNamespace(inputs=envelope, results={}, origin_run_id='run-a')
        blocked = changed.operation.next_step(state)
        self.assertIsInstance(blocked, CompleteOperation)
        self.assertEqual(json.loads(blocked.output)['code'], 'capability_contract_changed')

    def test_composes_capabilities_and_verifies_the_postcondition(self):
        report, results = drive(self.programs, self.envelope(), self.world)
        self.assertEqual((report['status'], report['decisions'], report['failures']), ('achieved', 0, []))
        self.assertEqual(self.world.shelves, {'a': 1, 'b': 5, 'out': 2})
        self.assertEqual(list(results), ['look', 'take', 'put', 'postcondition'])
        take = self.world.named('shelf.take')[0]
        self.assertEqual((take['shelf'], take['quantity'], take['ledger']), ('a', 2, 'ledger-a'))
        self.assertTrue(take['effect'].startswith('program-'))

    def test_declared_failure_takes_the_alternative_without_a_decision(self):
        self.world.locked.add('a')
        report, results = drive(self.programs, self.envelope(), self.world)
        self.assertEqual((report['status'], report['decisions']), ('achieved', 0))
        self.assertEqual(report['failures'], [{'step': 'take', 'code': 'shelf_locked'}])
        self.assertEqual(self.world.shelves, {'a': 3, 'b': 3, 'out': 2})
        self.assertIn('take_b', results)

    def test_undeclared_failure_reports_the_impediment_with_zero_decisions(self):
        report, _ = drive(self.programs, self.envelope(quantity=5), self.world,
                          decide=lambda step: self.fail('No model turn is allowed'))
        self.assertEqual((report['status'], report['code'], report['step']), ('blocked', 'shelf_empty', 'take'))
        self.assertEqual(self.world.named('shelf.put'), [])
        self.assertEqual(self.world.shelves, {'a': 3, 'b': 5, 'out': 0})

    def test_an_acknowledged_effect_that_did_not_happen_is_not_achievement(self):
        self.world.lost_puts = True
        report, _ = drive(self.programs, self.envelope(), self.world)
        self.assertEqual((report['status'], report['code'], report['step']),
                         ('partial', 'postcondition_unmet', 'postcondition'))

    def test_writes_without_a_postcondition_stay_unverified(self):
        program = {key: value for key, value in PROGRAM.items() if key != 'postcondition'}
        report, _ = drive(self.programs, self.envelope(program), self.world)
        self.assertEqual(report['status'], 'unverified')
        reading = {'objective': 'Read one shelf', 'steps': [PROGRAM['steps'][0]]}
        self.assertEqual(drive(self.programs, self.envelope(reading), World())[0]['status'], 'completed')

    def test_repetition_keeps_its_cursor_in_checkpoints_and_stops_on_its_condition(self):
        program = {'objective': 'Hold three units', 'steps': [
            {'id': 'loop', 'do': 'repeat', 'times': 10,
             'until': {'ref': 'seen.held', 'op': 'ge', 'value': 3},
             'body': [
                 {'id': 'one', 'do': 'call', 'capability': 'shelf.take', 'args': {'shelf': 'b', 'quantity': 1}},
                 {'id': 'seen', 'do': 'call', 'capability': 'shelf.read', 'args': {'shelf': 'b'}},
             ]},
            {'id': 'after', 'do': 'branch', 'when': {'ref': 'loop.iterations', 'op': 'eq', 'value': 3},
             'then': [{'id': 'done', 'do': 'finish', 'status': 'done'}],
             'else': [{'id': 'short', 'do': 'finish', 'status': 'partial', 'code': 'short_count'}]},
        ]}
        envelope = self.envelope(program)
        partial = {}
        report, results = drive(self.programs, envelope, self.world, results=partial)
        self.assertEqual(report['status'], 'unverified')
        self.assertEqual(list(results), ['loop:1.one', 'loop:1.seen', 'loop:2.one', 'loop:2.seen',
                                         'loop:3.one', 'loop:3.seen'])
        self.assertEqual(self.world.held, 3)
        effects = {call['effect'] for call in self.world.named('shelf.take')}
        self.assertEqual(len(effects), 3)
        # Replaying the same checkpoints selects nothing new: the cursor is the checkpoint set.
        again, _ = drive(self.programs, envelope, self.world, results=dict(results))
        self.assertEqual(again, report)
        self.assertEqual(len(self.world.named('shelf.take')), 3)

    def test_foreach_reads_ordered_items_and_exposes_only_its_final_count(self):
        program = {**COLLECTION_PROGRAM, 'steps': [*COLLECTION_PROGRAM['steps'],
            {'id': 'count', 'do': 'branch', 'when': {'ref': 'each.iterations', 'op': 'eq', 'value': 2},
             'else': [{'id': 'short', 'do': 'finish', 'status': 'partial'}]},
        ]}
        self.world.job = [{'shelf': 'a'}, {'shelf': 'b'}]
        envelope = self.envelope(program)
        report, results = drive(self.programs, envelope, self.world)
        self.assertEqual((report['status'], report['decisions']), ('achieved', 0))
        self.assertEqual(list(results), ['discovery', 'each:1.move', 'each:2.move', 'postcondition'])
        calls = self.world.named('shelf.take')
        self.assertEqual([(args['shelf'], args['quantity'], args['ledger']) for args in calls],
                         [('a', 1, 'ledger-a'), ('b', 2, 'ledger-a')])
        self.assertNotEqual(calls[0]['effect'], calls[1]['effect'])
        self.world.job = []
        again, _ = drive(self.programs, envelope, self.world, results=dict(results))
        self.assertEqual(again, report)
        self.assertEqual(len(self.world.named('job.read')), 1)
        self.assertEqual(len(self.world.named('shelf.take')), 2)

    def test_foreach_rejects_invalid_collections_before_any_effect(self):
        for value, reason in (
            ([], None),
            ('not an array', 'collection_invalid'),
            ([{'shelf': 'a'}] * 3, 'collection_limit_exceeded'),
        ):
            with self.subTest(value=value):
                world = World()
                world.job = value
                program = {**COLLECTION_PROGRAM, 'postcondition': None}
                report, _ = drive(self.programs, self.envelope(program), world)
                self.assertEqual((report['status'], report.get('code')),
                                 ('blocked' if reason else 'completed', reason))
                self.assertEqual(world.named('shelf.take'), [])

        steps = [COLLECTION_PROGRAM['steps'][0],
                 {**COLLECTION_PROGRAM['steps'][1], 'items': {'$ref': 'discovery.missing'}}]
        report, _ = drive(self.programs, self.envelope({**COLLECTION_PROGRAM, 'steps': steps}), self.world)
        self.assertEqual((report['status'], report['code']), ('blocked', 'unresolved_reference'))
        self.assertEqual(self.world.named('shelf.take'), [])

    def test_foreach_cannot_take_unbound_input_or_add_write_scopes(self):
        discovery, loop = COLLECTION_PROGRAM['steps']
        action = loop['body'][0]
        cases = (
            ([discovery, {**loop, 'items': []}], 'invalid_reference'),
            ([discovery, {**loop, 'items': {'$input': 'unknown'}}], 'invalid_reference'),
            ([discovery, {**loop, 'max_items': 65}], 'invalid_node'),
            ([discovery, {**loop, 'body': [{**action,
                'args': {**action['args'], 'ledger': {'$ref': 'each.item.ledger'}}}]}], 'reserved_argument'),
            ([discovery, loop, {'id': 'leak', 'do': 'call', 'capability': 'shelf.read',
                                'args': {'shelf': {'$ref': 'each.item'}}}], 'invalid_reference'),
        )
        for index, (steps, code) in enumerate(cases):
            with self.subTest(index=index, code=code):
                with self.assertRaises(ProgramError) as rejected:
                    self.envelope({**COLLECTION_PROGRAM, 'steps': steps})
                self.assertEqual(rejected.exception.code, code)
        with self.assertRaises(ProgramError) as rejected:
            self.envelope(COLLECTION_PROGRAM, scopes=('records.read',))
        self.assertEqual(rejected.exception.code, 'scope_denied')

    def test_foreach_input_consumes_the_existing_global_stage_budget(self):
        loop = {**COLLECTION_PROGRAM['steps'][1], 'items': {'$input': 'items'}}
        program = {'objective': 'Take items from named shelves', 'steps': [loop]}
        envelope = self.programs.envelope(program, parameters={'items': [{'shelf': 'a'}, {'shelf': 'b'}]},
                                          scopes=SCOPES, bindings={'ledger': 'ledger-a'},
                                          budget=ProgramBudget(steps=1))
        report, results = drive(self.programs, envelope, self.world)
        self.assertEqual((report['status'], report['code']), ('blocked', 'step_budget_exhausted'))
        self.assertEqual(list(results), ['each:1.move'])
        self.assertEqual(len(self.world.named('shelf.take')), 1)

    def test_foreach_treats_reference_shaped_items_as_receipt_data(self):
        self.world.job = [{'shelf': 'a', 'quantity': {'$ref': 'each.index'}}]
        discovery, loop = COLLECTION_PROGRAM['steps']
        move = loop['body'][0]
        args = {**move['args'], 'quantity': {'$ref': 'each.item.quantity'}}
        steps = [discovery, {**loop, 'body': [{**move, 'args': args}]}]
        report, results = drive(self.programs, self.envelope({**COLLECTION_PROGRAM, 'steps': steps}), self.world)
        self.assertEqual((report['status'], report['code']), ('blocked', 'invalid_arguments'))
        self.assertEqual(list(results), ['discovery'])
        self.assertEqual(self.world.named('shelf.take'), [])

    def test_retry_follows_only_outcomes_attested_as_applied_nothing(self):
        program = {'objective': 'Take two units', 'steps': [
            {'id': 'take', 'do': 'call', 'capability': 'shelf.take', 'args': {'shelf': 'a', 'quantity': 2},
             'retry': {'on': ['busy'], 'attempts': 3,
                       'wait': {'capability': 'job.read', 'until': {'path': 'state', 'op': 'eq', 'value': 'done'},
                                'timeout_seconds': 30, 'interval_seconds': 1}}},
        ]}
        self.world.busy = 1
        report, results = drive(self.programs, self.envelope(program), self.world)
        self.assertEqual(report['status'], 'unverified')
        self.assertEqual(list(results), ['take', 'take.h1', 'take.a2'])
        first, second = self.world.named('shelf.take')
        self.assertNotEqual(first['effect'], second['effect'])
        self.assertEqual(self.world.shelves['a'], 1)
        unsafe = {'objective': 'Unsafe retry', 'steps': [{**program['steps'][0], 'retry': {'on': ['shelf_empty']}}]}
        with self.assertRaises(ProgramError) as rejected:
            self.envelope(unsafe)
        self.assertEqual(rejected.exception.code, 'invalid_retry')

    def test_decision_is_bounded_validated_and_never_repeated_for_the_same_impediment(self):
        program = {'objective': 'Collect from the first shelf twice', 'on_undeclared': 'decide', 'steps': [
            {'id': 'loop', 'do': 'repeat', 'times': 2, 'body': [
                {'id': 'take', 'do': 'call', 'capability': 'shelf.take', 'args': {'shelf': 'a', 'quantity': 1}},
            ]},
        ]}
        self.world.locked.add('a')
        prompts = []

        def decide(step):
            prompts.append(step)
            return {'action': 'replan', 'reason': 'Use the open shelf', 'steps': [
                {'id': 'other', 'do': 'call', 'capability': 'shelf.take', 'args': {'shelf': 'b', 'quantity': 1}},
            ]}

        envelope = self.envelope(program, budget={'decisions': 1, 'steps': 64})
        report, results = drive(self.programs, envelope, self.world, decide=decide)
        self.assertEqual((report['status'], report['decisions']), ('unverified', 1))
        self.assertEqual(len(prompts), 1)
        self.assertEqual(prompts[0].key, 'loop:1.take.d')
        self.assertIn('shelf_locked', prompts[0].prompt)
        self.assertNotIn('ledger-a', prompts[0].prompt)
        self.assertEqual(list(results), ['loop:1.take', 'loop:1.take.d', 'loop:1.take.d.other',
                                         'loop:2.take', 'loop:2.take.d.other'])
        self.assertEqual(self.world.shelves, {'a': 3, 'b': 3, 'out': 0})

    def test_a_revision_cannot_widen_scopes_or_recurse_into_decisions(self):
        program = {'objective': 'Take one', 'on_undeclared': 'decide', 'steps': [
            {'id': 'take', 'do': 'call', 'capability': 'shelf.take', 'args': {'shelf': 'a', 'quantity': 1}},
        ]}
        self.world.locked.add('a')
        envelope = self.envelope(program, budget={'decisions': 2, 'steps': 64},
                                 scopes=('records.read', 'records.take'))
        for steps in (
            [{'id': 'p', 'do': 'call', 'capability': 'shelf.put', 'args': {'shelf': 'out', 'quantity': 1}}],
            [{'id': 'again', 'do': 'decide', 'question': 'And now?'}],
            [{'id': 'take', 'do': 'call', 'capability': 'shelf.take', 'args': {'shelf': 'b', 'quantity': 1}}],
            [{'id': 'x', 'do': 'call', 'capability': 'shelf.take',
              'args': {'shelf': 'b', 'quantity': 1, 'ledger': 'ledger-b'}}],
        ):
            with self.subTest(steps=steps):
                world = World()
                world.locked.add('a')
                report, _ = drive(self.programs, envelope, world,
                                  decide=lambda step: {'action': 'replan', 'reason': 'try', 'steps': steps})
                self.assertEqual((report['status'], report['code']), ('blocked', 'invalid_revision'))
                self.assertEqual(world.shelves, {'a': 3, 'b': 5, 'out': 0})

    def test_declared_decision_without_budget_reports_instead_of_asking(self):
        program = {'objective': 'Ask before acting', 'steps': [
            {'id': 'ask', 'do': 'decide', 'question': 'Which shelf should be used?'},
            {'id': 'take', 'do': 'call', 'capability': 'shelf.take', 'args': {'shelf': 'a', 'quantity': 1}},
        ]}
        report, _ = drive(self.programs, self.envelope(program), self.world,
                          decide=lambda step: self.fail('No model turn is allowed'))
        self.assertEqual((report['status'], report['code'], report['step']),
                         ('blocked', 'decision_budget_exhausted', 'ask'))
        self.assertEqual(self.world.calls, [])
        stopped, _ = drive(self.programs, self.envelope(program, budget={'decisions': 1, 'steps': 8}), self.world,
                           decide=lambda step: {'action': 'stop', 'reason': 'Nothing is needed'})
        self.assertEqual((stopped['status'], stopped['reason']), ('stopped', 'Nothing is needed'))

    def test_step_budget_ends_the_program_before_another_effect(self):
        report, results = drive(self.programs, self.envelope(budget={'decisions': 0, 'steps': 2}), self.world)
        self.assertEqual((report['status'], report['code'], report['step']),
                         ('blocked', 'step_budget_exhausted', 'put'))
        self.assertEqual(list(results), ['look', 'take'])

    def test_validation_rejects_everything_outside_the_typed_contract(self):
        def call(**fields):
            return {'id': 'n', 'do': 'call', 'capability': 'shelf.read', 'args': {'shelf': 'a'}, **fields}

        cases = {
            'unknown_capability': [call(capability='shell.run')],
            'scope_denied': [{'id': 'n', 'do': 'call', 'capability': 'note.write', 'args': {'shelf': 'a'}}],
            'reserved_argument': [{'id': 'n', 'do': 'call', 'capability': 'shelf.take',
                                   'args': {'shelf': 'a', 'quantity': 1, 'effect': 'chosen'}}],
            'invalid_arguments': [call(args={'shelf': 'a', 'path': '/tmp'})],
            'duplicate_node': [call(), call()],
            'invalid_reference': [call(args={'shelf': {'$ref': 'missing.name'}})],
            'write_in_read_position': [{'id': 'n', 'do': 'wait', 'capability': 'shelf.take',
                                        'args': {'shelf': 'a', 'quantity': 1},
                                        'until': {'path': 'ok', 'op': 'truthy'}}],
            'invalid_node': [{'id': 'n', 'do': 'eval', 'code': 'import os'}],
            'invalid_predicate': [call(expect={'path': 'count', 'op': 'matches', 'value': '.*'})],
            'program_too_deep': [{'id': 'a', 'do': 'repeat', 'times': 2, 'body': [
                {'id': 'b', 'do': 'repeat', 'times': 2, 'body': [
                    {'id': 'c', 'do': 'repeat', 'times': 2, 'body': [call()]}]}]}],
        }
        for code, steps in cases.items():
            with self.subTest(code=code), self.assertRaises(ProgramError) as rejected:
                self.envelope({'objective': 'Invalid', 'steps': steps})
            self.assertEqual(rejected.exception.code, code)
        with self.assertRaises(ProgramError) as rejected:
            self.programs.envelope(PROGRAM, parameters={'quantity': 2}, scopes=SCOPES)
        self.assertEqual(rejected.exception.code, 'binding_missing')
        with self.assertRaises(ProgramError) as rejected:
            self.envelope(budget={'decisions': 3, 'steps': 8})
        self.assertEqual(rejected.exception.code, 'invalid_budget')
        with self.assertRaises(ProgramError):
            self.envelope({**PROGRAM, 'postcondition': {'capability': 'shelf.put', 'args': {'shelf': 'out', 'quantity': 1},
                                                        'expect': {'path': 'ok', 'op': 'truthy'}}})

    def test_references_do_not_hide_literal_required_or_unexpected_keys(self):
        program = {'objective': 'Wait for the observed shelf', 'steps': [
            {'id': 'job', 'do': 'call', 'capability': 'job.read'},
            {'id': 'wait', 'do': 'wait', 'capability': 'shelf.read', 'args': {},
             'until': {'path': 'count', 'op': 'ge', 'value': 1}},
        ]}
        value = {'$ref': 'job.state'}
        for args, diagnostic in (({'id': value}, 'required property'),
                                 ({'shelf': value, 'id': value}, 'Additional properties')):
            with self.subTest(args=args), self.assertRaises(ProgramError) as rejected:
                self.envelope({**program, 'steps': [program['steps'][0], {**program['steps'][1], 'args': args}]})
            self.assertEqual(rejected.exception.code, 'invalid_arguments')
            self.assertIn(diagnostic, str(rejected.exception))
        valid = {**program, 'steps': [program['steps'][0], {**program['steps'][1], 'args': {'shelf': value}}]}
        self.world.job = 'b'
        report, _ = drive(self.programs, self.envelope(valid), self.world)
        self.assertEqual(report['status'], 'completed')
        self.assertEqual(self.world.named('shelf.read'), [{'shelf': 'b'}])

    def test_symbolic_objects_and_value_dependent_schema_stay_deferred(self):
        schema = {'type': 'object', 'properties': {'payload': SHELF}}
        conditional = {**SHELF, 'properties': {**SHELF['properties'], 'count': {'type': 'integer'}},
                       'if': {'properties': {'shelf': {'const': 'a'}}}, 'else': {'required': ['count']}}
        capabilities = ProgramCapabilities((
            ProgramCapability('nested.read', 'records', 'nested', schema),
            ProgramCapability('conditional.read', 'records', 'conditional', conditional),
        ))
        programs = TypedPrograms(capabilities)
        def check(capability, args, parameter):
            plan = {'objective': 'Inspect the argument after it resolves', 'steps': [
                {'id': 'read', 'do': 'call', 'capability': capability, 'args': args}]}
            return programs.envelope(plan, parameters={'input': parameter})

        value = {'$input': 'input'}
        with self.assertRaises(ProgramError) as rejected:
            check('nested.read', {'payload': {'id': value}}, 'a')
        self.assertEqual(rejected.exception.code, 'invalid_arguments')
        deferred = check('nested.read', {'payload': value}, {'shelf': 'a'})
        result = programs.simulate(deferred, lambda name, args, step: {'ok': args == {'payload': {'shelf': 'a'}}})
        self.assertEqual(result['report']['status'], 'completed')
        deferred = check('conditional.read', {'shelf': value}, 'a')
        result = programs.simulate(deferred, lambda name, args, step: {'ok': args == {'shelf': 'a'}})
        self.assertEqual(result['report']['status'], 'completed')
        deferred = check('conditional.read', {'shelf': value}, 'b')
        result = programs.simulate(deferred, lambda name, args, step: self.fail('Invalid arguments reached a tool'))
        self.assertEqual((result['report']['status'], result['report']['code']), ('blocked', 'invalid_arguments'))

    def test_envelope_is_canonical_and_selection_is_stable(self):
        envelope = self.envelope()
        self.assertEqual(self.programs.envelope(envelope['program'], parameters=envelope['parameters'],
                                                scopes=envelope['scopes'], budget=envelope['budget'],
                                                bindings=envelope['bindings']), envelope)
        request = SimpleNamespace(input=self.programs.request_input(envelope))
        # Without a host admission the envelope selects nothing, whoever asks.
        for context in (None, SELECTOR_CONTEXT):
            with self.assertRaises(PermissionError):
                self.programs.select(request, context)
        selector = selector_programs()
        selected = selector.select(request, SELECTOR_CONTEXT)
        self.assertEqual((selected.name, selected.inputs, selected.resume_run_id), ('typed-program', envelope, None))
        self.assertEqual(selector.select(request, SELECTOR_CONTEXT).inputs, selected.inputs)
        # The fixture admits its own context and envelope only.
        for context in (None, SimpleNamespace(actor='selector-fixture')):
            with self.assertRaises(PermissionError):
                selector.select(request, context)
        for changes in ({'bindings': {'ledger': 'ledger-b'}}, {'scopes': SCOPES + ('records.note',)}):
            other = selector.envelope(PROGRAM, **{'parameters': {'quantity': 2}, 'scopes': SCOPES,
                                                  'bindings': {'ledger': 'ledger-a'}, **changes})
            with self.assertRaises(PermissionError):
                selector.select(SimpleNamespace(input=selector.request_input(other)), SELECTOR_CONTEXT)
        for ordinary in ('Move two units', json.dumps({'message': 'hello'}),
                         json.dumps({PROGRAM_INPUT_KEY: envelope, 'extra': 1})):
            self.assertIsNone(self.programs.select(SimpleNamespace(input=ordinary), None))
            self.assertIsNone(selector.select(SimpleNamespace(input=ordinary), SELECTOR_CONTEXT))
        guarded = TypedPrograms(registry(), admit=lambda request, context, envelope: context == 'owner')
        guarded_request = SimpleNamespace(input=guarded.request_input(guarded.envelope(
            PROGRAM, parameters={'quantity': 2}, scopes=SCOPES, bindings={'ledger': 'ledger-a'})))
        self.assertIsNotNone(guarded.select(guarded_request, 'owner'))
        with self.assertRaises(PermissionError):
            guarded.select(guarded_request, 'someone-else')

    def test_effect_scope_keeps_domain_keys_stable_across_admissions(self):
        scoped = self.programs.envelope(PROGRAM, parameters={'quantity': 2}, scopes=SCOPES,
                                        bindings={'ledger': 'ledger-a'}, effect_scope='objective-a:1')
        state = SimpleNamespace(inputs=MappingProxyType(scoped), results=MappingProxyType({'look': {'ok': True}}),
                                origin_run_id='run-a')
        later = SimpleNamespace(inputs=MappingProxyType(scoped), results=MappingProxyType({'look': {'ok': True}}),
                                origin_run_id='run-b')
        first, second = self.programs.operation.next_step(state), self.programs.operation.next_step(later)
        self.assertIsInstance(first, ToolStep)
        self.assertEqual(first.args['effect'], second.args['effect'])
        self.assertTrue(first.idempotent)
        plain = SimpleNamespace(inputs=MappingProxyType(self.envelope()), results=MappingProxyType({'look': {'ok': True}}),
                                origin_run_id='run-b')
        self.assertNotEqual(self.programs.operation.next_step(plain).args['effect'], first.args['effect'])

    def test_non_idempotent_writes_keep_the_uncertain_effect_rule(self):
        programs = TypedPrograms(registry())
        envelope = programs.envelope({'objective': 'Write a note', 'steps': [
            {'id': 'n', 'do': 'call', 'capability': 'note.write', 'args': {'shelf': 'a'}}]},
            scopes=('records.note',))
        step = programs.operation.next_step(SimpleNamespace(
            inputs=MappingProxyType(envelope), results=MappingProxyType({}), origin_run_id='run-a'))
        self.assertIsInstance(step, ToolStep)
        self.assertFalse(step.idempotent)
        self.assertEqual(step.args, {'shelf': 'a'})

    def test_receipts_are_read_from_structured_text_or_native_results(self):
        self.assertEqual(receipt_of({'structuredContent': {'ok': False, 'code': 'x'}, 'content': []}),
                         {'ok': False, 'code': 'x'})
        self.assertEqual(receipt_of({'content': [{'type': 'text', 'text': '{"ok": true, "n": 1}'}]}),
                         {'ok': True, 'n': 1})
        self.assertEqual(receipt_of({'ok': True}), {'ok': True})
        self.assertEqual(receipt_of('plain'), {'value': 'plain'})

    def test_simulation_replays_recorded_receipts_without_io(self):
        envelope = self.envelope()
        _, results = drive(self.programs, envelope, self.world)
        recorded = self.programs.trace(envelope, results)
        self.assertEqual(recorded['report']['status'], 'achieved')
        self.assertEqual([call['capability'] for call in recorded['trace']],
                         ['shelf.read', 'shelf.take', 'shelf.put', 'shelf.read'])
        self.assertNotIn('effect', recorded['trace'][1]['args'])
        answers = {json.dumps([call['capability'], call['args']], sort_keys=True): call['receipt']
                   for call in recorded['trace']}
        replayed = self.programs.simulate(
            envelope, lambda name, args, key: answers.get(json.dumps([name, dict(args)], sort_keys=True)))
        self.assertEqual(replayed['report']['status'], 'achieved')
        diverged = self.programs.simulate(self.envelope(quantity=1), lambda name, args, key: answers.get(
            json.dumps([name, dict(args)], sort_keys=True)))
        self.assertEqual((diverged['report']['status'], diverged['report']['code']), ('diverged', 'unrecorded_step'))


class Policy:
    async def authorize(self, context, action, resource, *, audience=()):
        return context.authority.subject_id == 'owner-a' and (
            resource.kind != 'session' or resource.resource_id == context.session_id)


class Grants:
    def __init__(self):
        self.calls = 0
        self.captured = {}

    async def capture(self, request, context, **binding):
        self.calls += 1
        if request.run_id not in self.captured:
            self.captured[request.run_id] = OperationGrant('grant-' + request.run_id, binding['expires_at'])
        self.binding = binding
        return self.captured[request.run_id]

    async def validate(self, context):
        return context.deferred and context.delegation_id in {grant.id for grant in self.captured.values()}


class DurableTypedProgramTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name)
        principal = PrincipalRef('host-a', 'tenant-a', 'owner-a')
        self.context = ExecutionContext(principal, principal, principal, 'session-a', 'agent-a', (principal,))
        self.grants = Grants()
        self.world = World()
        self.inference = AsyncMock()
        self.principal = principal
        self.programs = TypedPrograms(registry(), max_budget=ProgramBudget(decisions=2, steps=64), admit=self.admit)

    def admit(self, request, context, envelope):
        """The fixture host's admission for the real runtime.

        Only the fixture owner, as author, initiator and authority, in its own
        session on this agent may run an envelope, and only one that stays
        inside the fixture scopes with the fixture ledger binding. A deferred
        context must carry a delegation this host captured.
        """
        return (isinstance(context, ExecutionContext)
                and context.author == context.initiator == context.authority == self.principal
                and context.session_id == request.session_id == 'session-a' and context.agent_id == 'agent-a'
                and (not context.deferred
                     or context.delegation_id in {grant.id for grant in self.grants.captured.values()})
                and envelope.get('bindings') == {'ledger': 'ledger-a'}
                and set(envelope.get('scopes') or ()) <= set(SCOPES))

    async def runtime(self, read_job=None):
        async def read_shelf(args, context):
            return self.world.read_shelf(args)

        async def take(args, context):
            self.assertTrue(context.deferred)
            return self.world.take(args)

        async def put(args, context):
            return self.world.put(args)

        async def default_job(args, context):
            return self.world.read_job(args)

        functions = {'read_shelf': read_shelf, 'read_job': read_job or default_job, 'take': take, 'put': put}
        authorizer = Policy()
        catalog = CapabilityCatalog(authorizer)
        source = FunctionSource(tuple(ToolDefinition(name, name, {}) for name in functions), functions)
        catalog.register('records', source, source, target_label='Records')
        agent = SimpleNamespace(config={}, capability_pool=None, initialize=AsyncMock(), shutdown=AsyncMock())
        definitions = (self.programs.operation,)
        inference = SimpleNamespace(complete=self.inference)
        executor = AgentExecutor(agent, operations=definitions, resolve_operation=self.programs.select,
                                 operation_inference=inference)
        runner = DurableOperationRunner(operations=definitions, resolve_operation=self.programs.select,
                                        delegation=self.grants, operation_inference=inference, poll_seconds=.01)
        runtime = Runtime(RuntimeSettings('agent-a', self.path),
                          RuntimeServices(SqliteRuntimeStore(self.path / 'state.sqlite'), executor, authorizer,
                                          catalog, delegations=self.grants),
                          modules=(executor, runner))
        await runtime.start()
        self.addAsyncCleanup(runtime.close)
        return runtime, runner

    def request(self, envelope, run_id='run-a'):
        return RunRequest(run_id, self.context.session_id, 'program-' + run_id, self.programs.request_input(envelope))

    async def finished(self, runner, run_id='run-a', *, timeout=6):
        async with asyncio.timeout(timeout):
            while True:
                record = await runner.get_run(run_id, self.context)
                if record.terminal:
                    return record
                await asyncio.sleep(.01)

    def waiting_program(self):
        return {**PROGRAM, 'steps': [
            *PROGRAM['steps'][:2],
            {'id': 'ready', 'do': 'wait', 'capability': 'job.read',
             'until': {'path': 'state', 'op': 'eq', 'value': 'done'}, 'timeout_seconds': 30, 'interval_seconds': .1},
            PROGRAM['steps'][2],
        ]}

    async def test_runs_under_one_grant_with_no_inference(self):
        envelope = self.programs.envelope(PROGRAM, parameters={'quantity': 2}, scopes=SCOPES,
                                          bindings={'ledger': 'ledger-a'})
        runtime, runner = await self.runtime()
        accepted = await runner.submit(self.request(envelope), self.context)
        self.assertEqual(accepted.run_id, 'run-a')
        result = await self.finished(runner)
        self.assertEqual(result.status, 'success')
        self.assertEqual(json.loads(result.output)['status'], 'achieved')
        self.assertEqual(self.world.shelves, {'a': 1, 'b': 5, 'out': 2})
        self.inference.assert_not_awaited()
        self.assertEqual(self.grants.calls, 1)
        self.assertEqual(self.grants.binding['operation_name'], 'typed-program')

    async def test_restart_resumes_from_checkpoints_without_a_second_effect_or_a_model_turn(self):
        entered = asyncio.Event()
        ready = False

        async def read_job(args, context):
            entered.set()
            if not ready:
                await asyncio.Future()
            return {'ok': True, 'state': 'done'}

        envelope = self.programs.envelope(self.waiting_program(), parameters={'quantity': 2}, scopes=SCOPES,
                                          bindings={'ledger': 'ledger-a'})
        runtime, runner = await self.runtime(read_job)
        await runner.submit(self.request(envelope), self.context)
        await asyncio.wait_for(entered.wait(), 4)
        before = await runner.events('run-a', 0, self.context)
        status = self.programs.status(envelope, before)
        self.assertEqual((status['state'], status['step'], status['capability'], status['completed']),
                         ('waiting', 'ready', 'job.read', 2))
        self.assertEqual(status['decisions'], {'used': 0, 'budget': 0})
        # A status read appends no event and captures no authority.
        self.assertEqual(len(await runner.events('run-a', 0, self.context)), len(before))
        self.assertEqual(self.grants.calls, 1)
        await runtime.close()
        ready = True
        recovered, next_runner = await self.runtime(read_job)
        result = await self.finished(next_runner)
        self.assertEqual((result.status, json.loads(result.output)['status']), ('success', 'achieved'))
        self.assertEqual(result.run_id, 'run-a')
        self.assertEqual(len(self.world.named('shelf.take')), 1)
        self.assertEqual(len(self.world.named('shelf.put')), 1)
        self.assertEqual(self.world.shelves, {'a': 1, 'b': 5, 'out': 2})
        self.assertEqual(self.grants.calls, 1)
        self.inference.assert_not_awaited()
        finished = self.programs.status(envelope, await next_runner.events('run-a', 0, self.context))
        self.assertEqual((finished['state'], finished['report']['status']), ('finished', 'achieved'))

    async def test_restart_during_finite_settlement_does_not_start_the_job_again(self):
        entered = asyncio.Event()
        ready = False
        original_take = self.world.take
        self.world.take = lambda args: {**original_take(args), 'status': 'started', 'job': {'id': 'job-a'}}
        self.programs = TypedPrograms(settlement_registry(), admit=self.admit)

        async def read_job(args, context):
            self.assertEqual(args, {'job': 'job-a'})
            self.assertTrue(context.deferred)
            entered.set()
            if not ready:
                await asyncio.Future()
            return {'ok': True, 'data': {'phase': 'completed'}}

        envelope = self.programs.envelope(PROGRAM, parameters={'quantity': 2}, scopes=SCOPES,
                                          bindings={'ledger': 'ledger-a'})
        runtime, runner = await self.runtime(read_job)
        await runner.submit(self.request(envelope), self.context)
        await asyncio.wait_for(entered.wait(), 4)
        status = self.programs.status(envelope, await runner.events('run-a', 0, self.context))
        self.assertEqual((status['state'], status['step']), ('waiting', 'take.settle'))
        self.assertEqual(self.world.named('shelf.put'), [])
        await runtime.close()
        ready = True
        _, recovered = await self.runtime(read_job)
        result = await self.finished(recovered)
        self.assertEqual((result.status, json.loads(result.output)['status']), ('success', 'achieved'))
        self.assertEqual(len(self.world.named('shelf.take')), 1)
        self.assertEqual(len(self.world.named('shelf.put')), 1)
        self.assertEqual(self.grants.calls, 1)
        self.inference.assert_not_awaited()

    async def test_foreach_restart_reads_no_second_collection_and_applies_each_item_once(self):
        waited = asyncio.Event()
        ready = False
        observations = 0

        async def read_job(args, context):
            nonlocal observations
            observations += 1
            if observations == 1:
                return {'ok': True, 'state': [{'shelf': 'a'}, {'shelf': 'b'}]}
            waited.set()
            if not ready:
                await asyncio.Future()
            return {'ok': True, 'state': 'done'}

        discovery, loop = COLLECTION_PROGRAM['steps']
        hold = {'id': 'hold', 'do': 'wait', 'capability': 'job.read',
                'until': {'path': 'state', 'op': 'eq', 'value': 'done'}, 'interval_seconds': .1}
        program = {**COLLECTION_PROGRAM, 'steps': [discovery, {**loop, 'body': [*loop['body'], hold]}]}
        envelope = self.programs.envelope(program, scopes=SCOPES, bindings={'ledger': 'ledger-a'})
        runtime, runner = await self.runtime(read_job)
        await runner.submit(self.request(envelope), self.context)
        await asyncio.wait_for(waited.wait(), 4)
        self.assertEqual([args['shelf'] for args in self.world.named('shelf.take')], ['a'])
        await runtime.close()
        ready = True
        _, successor = await self.runtime(read_job)
        finished = await self.finished(successor)
        self.assertEqual((finished.status, json.loads(finished.output)['status']), ('success', 'achieved'))
        self.assertEqual([args['shelf'] for args in self.world.named('shelf.take')], ['a', 'b'])
        self.assertEqual(self.grants.calls, 1)
        self.inference.assert_not_awaited()

    async def test_a_decision_is_one_checkpointed_inference_within_the_admitted_budget(self):
        program = {'objective': 'Take two units', 'on_undeclared': 'decide', 'steps': [
            {'id': 'take', 'do': 'call', 'capability': 'shelf.take', 'args': {'shelf': 'a', 'quantity': 2}},
        ]}
        self.world.locked.add('a')
        self.inference.return_value = SimpleNamespace(content=json.dumps({
            'action': 'replan', 'reason': 'The first shelf is locked', 'steps': [
                {'id': 'other', 'do': 'call', 'capability': 'shelf.take', 'args': {'shelf': 'b', 'quantity': 2}}],
        }))
        envelope = self.programs.envelope(program, scopes=SCOPES, bindings={'ledger': 'ledger-a'},
                                          budget=ProgramBudget(decisions=1, steps=16))
        runtime, runner = await self.runtime()
        await runner.submit(self.request(envelope), self.context)
        result = await self.finished(runner)
        report = json.loads(result.output)
        self.assertEqual((result.status, report['status'], report['decisions']), ('success', 'unverified', 1))
        self.assertEqual(self.inference.await_count, 1)
        self.assertEqual(self.world.shelves, {'a': 3, 'b': 3, 'out': 0})
        # Submitting the same request again returns the recorded result with no new decision.
        self.assertEqual((await runner.submit(self.request(envelope), self.context)).output, result.output)
        self.assertEqual(self.inference.await_count, 1)

    async def test_ordinary_input_is_not_selected_as_a_program(self):
        self.assertIsNone(self.programs.select(RunRequest('run-b', 'session-a', 'key-b', 'Move two units'), self.context))

    async def test_the_host_admits_only_its_own_actor_session_and_binding(self):
        def context(subject='owner-a', session='session-a', agent='agent-a', **fields):
            principal = PrincipalRef('host-a', 'tenant-a', subject)
            return ExecutionContext(principal, principal, principal, session, agent, (principal,), **fields)

        envelope = self.programs.envelope(PROGRAM, parameters={'quantity': 2}, scopes=SCOPES,
                                          bindings={'ledger': 'ledger-a'})
        request = self.request(envelope)
        self.assertEqual(self.programs.select(request, self.context).inputs, envelope)
        for refused in (None, SELECTOR_CONTEXT, context(subject='owner-b'), context(session='session-b'),
                        context(agent='agent-b'), context(deferred=True, delegation_id='grant-forged')):
            with self.subTest(context=refused), self.assertRaises(PermissionError):
                self.programs.select(request, refused)
        with self.assertRaises(PermissionError):
            self.programs.select(RunRequest('run-a', 'session-b', 'program-run-a', request.input), self.context)
        for changes in ({'bindings': {'ledger': 'ledger-b'}}, {'scopes': SCOPES + ('records.note',)}):
            other = self.programs.envelope(PROGRAM, **{'parameters': {'quantity': 2}, 'scopes': SCOPES,
                                                       'bindings': {'ledger': 'ledger-a'}, **changes})
            with self.subTest(changes=changes), self.assertRaises(PermissionError):
                self.programs.select(self.request(other), self.context)
        self.assertEqual(self.grants.calls, 0)


if __name__ == '__main__':
    unittest.main()
