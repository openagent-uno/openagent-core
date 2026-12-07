from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType, SimpleNamespace
import unittest

from openagent_core.contracts import canonical_json
from openagent_core.operations import CompleteOperation
from openagent_core.procedures import (ProcedureContract, ProcedureLibrary, ProcedureRejected, recording_digest,
                                       recording_from_run)
from openagent_core.programs import ProgramCapabilities, ProgramCapability, TypedPrograms


SHELF = {'type': 'object', 'additionalProperties': False, 'required': ['shelf'],
         'properties': {'shelf': {'type': 'string'}}}
MOVE = {'type': 'object', 'additionalProperties': False, 'required': ['shelf', 'quantity'],
        'properties': {'shelf': {'type': 'string'}, 'quantity': {'type': 'integer', 'minimum': 1}}}
SCOPES = ('records.read', 'records.take', 'records.put')
PARAMETERS = {'type': 'object', 'additionalProperties': False, 'required': ['quantity'],
              'properties': {'quantity': {'type': 'integer', 'minimum': 1, 'maximum': 64}}}
POSTCONDITION = {'capability': 'shelf.read', 'args': {'shelf': 'out'},
                 'expect': {'path': 'count', 'op': 'ge', 'value': {'$input': 'quantity'}}}
LOOK = {'id': 'look', 'do': 'call', 'capability': 'shelf.read', 'args': {'shelf': 'a'}}
TAKE = {'id': 'take', 'do': 'call', 'capability': 'shelf.take',
        'args': {'shelf': 'a', 'quantity': {'$input': 'quantity'}}}
TAKE_B = {'id': 'take_b', 'do': 'call', 'capability': 'shelf.take',
          'args': {'shelf': 'b', 'quantity': {'$input': 'quantity'}}}
PUT = {'id': 'put', 'do': 'call', 'capability': 'shelf.put',
       'args': {'shelf': 'out', 'quantity': {'$input': 'quantity'}}}
BODY = {'objective': 'Move the requested units to the out shelf', 'steps': [LOOK, TAKE, PUT]}
EXTENDED = {'objective': BODY['objective'], 'steps': [LOOK, {**TAKE, 'on': {'shelf_empty': [TAKE_B]}}, PUT]}
REGRESSED = {'objective': BODY['objective'], 'steps': [{**LOOK, 'args': {'shelf': 'b'}}, TAKE, PUT]}


def registry(take_revision='1'):
    return ProgramCapabilities((
        ProgramCapability('shelf.read', 'records', 'read_shelf', SHELF, scopes=('records.read',)),
        ProgramCapability('shelf.take', 'records', 'take', MOVE, effect='write', idempotent=True,
                          scopes=('records.take',), idempotency_argument='effect', bound_arguments=('ledger',),
                          outcomes=('protected', 'shelf_empty'), revision=take_revision),
        ProgramCapability('shelf.put', 'records', 'put', MOVE, effect='write', idempotent=True,
                          scopes=('records.put',), idempotency_argument='effect', bound_arguments=('ledger',)),
    ))


class World:
    def __init__(self, **shelves):
        self.shelves = {'a': 3, 'b': 5, 'out': 0, **shelves}
        self.lost_puts = False

    def call(self, tool, args):
        if tool == 'read_shelf':
            return {'ok': True, 'count': self.shelves[args['shelf']]}
        if tool == 'take':
            if self.shelves[args['shelf']] < args['quantity']:
                return {'ok': False, 'code': 'shelf_empty', 'effects': 'none'}
            self.shelves[args['shelf']] -= args['quantity']
            return {'ok': True, 'taken': args['quantity']}
        if not self.lost_puts:
            self.shelves[args['shelf']] += args['quantity']
        return {'ok': True, 'put': args['quantity']}


def contract(**changes):
    fields = dict(family='shelf.move', parameters=PARAMETERS, scopes=SCOPES,
                  capabilities={'shelf.read': '1', 'shelf.take': '1', 'shelf.put': '1'},
                  postcondition=POSTCONDITION, invariants=('other-shelves-untouched',), failures=('shelf_empty',))
    fields.update(changes)
    return ProcedureContract(**fields)


class ProcedureLibraryTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name) / 'catalog' / 'procedures.json'
        self.programs = TypedPrograms(registry())
        self.runs = {}
        self.library = ProcedureLibrary(self.path, self.programs, origin='agent-a', now=lambda: 1000.0,
                                        verify_evidence=self.verify_run)

    def verify_run(self, claim):
        """The fixture host: vouch only for runs this test executed against a World.

        A claim holds when the run is on file for the claiming origin, its
        recording is exactly the one the run produced, it ran the claimed body
        under the claimed contract, and a verified run is offered as evidence
        while an unverified one is offered as a failure.
        """
        run = self.runs.get((claim['origin'], claim['run_id']))
        return (run is not None and claim['run_digest'] == run['run_digest']
                and claim['body_digest'] == run['body_digest']
                and (claim['family'], claim['contract_digest']) == run['contract']
                and claim['intent'] == ('evidence' if run['status'] == 'achieved' else 'failure'))

    def run_body(self, body, world, *, quantity=2, identifier='run-a', programs=None, postcondition=POSTCONDITION,
                 under=None):
        """Execute a body against a World and file the run with the fixture host.

        ``under`` is the contract the run is granted and filed under. It
        defaults to the base contract; a test that submits the run under
        another contract names that contract here explicitly.
        """
        programs = programs or self.programs
        under = under or contract()
        origin = 'agent-a'
        envelope = programs.envelope({**body, 'postcondition': postcondition}, parameters={'quantity': quantity},
                                     scopes=under.scopes, bindings={'ledger': 'ledger-a'})
        program = envelope['program']
        ran = {name: program[name] for name in ('objective', 'steps', 'on_undeclared')}
        results = {}
        for _ in range(64):
            step = programs.operation.next_step(SimpleNamespace(
                inputs=MappingProxyType(envelope), results=MappingProxyType(dict(results)), origin_run_id=identifier))
            if isinstance(step, CompleteOperation):
                recording = recording_from_run(programs, envelope, results, identifier=identifier, origin=origin,
                                               at=1.0)
                self.runs[origin, identifier] = {
                    'run_digest': recording_digest(recording), 'status': recording['status'],
                    'body_digest': sha256(canonical_json(ran).encode()).hexdigest(),
                    'contract': (under.family, under.digest)}
                return recording
            results[step.key] = world.call(step.tool_name, dict(step.args))
        raise AssertionError('The body did not conclude')

    def stored(self):
        return json.loads(self.path.read_text())['revisions']

    def test_verified_experience_becomes_a_candidate_and_identical_reuse_adds_no_version(self):
        evidence = self.run_body(BODY, World())
        self.assertEqual(evidence['status'], 'achieved')
        self.assertNotIn('effect', evidence['calls'][1]['args'])
        self.assertNotIn('ledger', evidence['calls'][1]['args'])
        first = self.library.record(contract(), BODY, evidence)
        self.assertEqual((first['version'], first['status'], first['parent'], first['origin']),
                         (1, 'candidate', None, 'agent-a'))
        self.assertEqual(first['contract_digest'], contract().digest)
        again = self.library.record(contract(), BODY, self.run_body(BODY, World(), quantity=1, identifier='run-b'))
        self.assertEqual((again['version'], [item['id'] for item in again['evidence']]), (1, ['run-a', 'run-b']))
        self.assertEqual(len(self.stored()), 1)
        self.assertEqual([item['version'] for item in self.library.find('shelf.move', scopes=SCOPES)], [1])
        other = ProcedureLibrary(self.path, self.programs, origin='agent-b')
        self.assertEqual(other.find('shelf.move', scopes=SCOPES), [])
        self.assertEqual(self.library.find('shelf.other', scopes=SCOPES), [])
        self.assertEqual(self.library.find('shelf.move', scopes=('records.read',)), [])

    def test_only_a_verified_replayable_execution_admits_a_procedure(self):
        world = World()
        world.lost_puts = True
        unverified = self.run_body(BODY, world)
        self.assertEqual(unverified['status'], 'partial')
        for evidence, changes, code in (
            (unverified, {}, 'unverified_evidence'),
            ({**self.run_body(BODY, World()), 'calls': self.run_body(BODY, World())['calls'][:2]}, {},
             'unverified_evidence'),
            (self.run_body(BODY, World()), {'postcondition': None}, 'unverifiable'),
            (self.run_body(BODY, World()), {'capabilities': {'shelf.read': '1', 'shelf.take': '0', 'shelf.put': '1'}},
             'capability_revision'),
        ):
            with self.subTest(code=code), self.assertRaises(ProcedureRejected) as rejected:
                self.library.record(contract(**changes), BODY, evidence)
            self.assertEqual(rejected.exception.code, code)
        self.assertFalse(self.path.exists())
        with self.assertRaises(ProcedureRejected) as rejected:
            self.library.record(contract(scopes=('records.read',)), BODY, self.run_body(BODY, World()))
        self.assertEqual(rejected.exception.code, 'invalid_body')

    def test_a_changed_body_is_the_next_version_only_when_old_recordings_still_pass(self):
        self.library.record(contract(), BODY, self.run_body(BODY, World()))
        scarce = self.run_body(EXTENDED, World(a=1), identifier='run-scarce')
        self.assertEqual(scarce['status'], 'achieved')
        self.assertEqual([call['args']['shelf'] for call in scarce['calls']], ['a', 'a', 'b', 'out', 'out'])
        second = self.library.record(contract(), EXTENDED, scarce)
        self.assertEqual((second['version'], second['status']), (2, 'candidate'))
        self.assertEqual(second['parent'], {'contract_digest': contract().digest, 'version': 1})
        with self.assertRaises(ProcedureRejected) as rejected:
            self.library.record(contract(), REGRESSED, self.run_body(REGRESSED, World(), identifier='run-regressed'))
        self.assertEqual(rejected.exception.code, 'regression')
        self.assertEqual(rejected.exception.detail['evidence'], 'run-scarce')
        self.assertEqual([(item['version'], item['body_digest'] == second['body_digest']) for item in self.stored()],
                         [(1, False), (2, True)])
        self.assertEqual([item['version'] for item in self.library.find('shelf.move', scopes=SCOPES)], [2, 1])

    def test_a_changed_contract_is_a_variant_and_wider_scopes_are_never_promoted(self):
        parent = self.library.record(contract(), BODY, self.run_body(BODY, World()))
        wider = contract(scopes=SCOPES + ('records.audit',))
        with self.assertRaises(ProcedureRejected) as rejected:
            self.library.record(wider, BODY, self.run_body(BODY, World(), under=wider),
                                variant_of={'contract_digest': 'f' * 64, 'version': 1})
        self.assertEqual(rejected.exception.code, 'unknown_parent')
        variant = self.library.record(wider, BODY, self.run_body(BODY, World(), under=wider),
                                      variant_of={'contract_digest': parent['contract_digest'], 'version': 1})
        self.assertNotEqual(variant['contract_digest'], parent['contract_digest'])
        self.assertEqual((variant['version'], variant['parent']),
                         (1, {'contract_digest': parent['contract_digest'], 'version': 1}))
        with self.assertRaises(ProcedureRejected) as rejected:
            self.library.promote('shelf.move', variant['contract_digest'], 1)
        self.assertEqual(rejected.exception.code, 'widens_permissions')
        self.assertEqual({item['contract_digest']: item['status'] for item in self.stored()},
                         {parent['contract_digest']: 'candidate', variant['contract_digest']: 'candidate'})

    def test_promotion_needs_protection_cases_and_reuse_runs_under_fresh_authority(self):
        revision = self.library.record(contract(), EXTENDED, self.run_body(EXTENDED, World(a=1)))
        protected = {'id': 'case-protected', 'parameters': {'quantity': 2}, 'expect': 'blocked',
                     'forbidden': ['shelf.put'], 'calls': [
                         {'capability': 'shelf.read', 'args': {'shelf': 'a'}, 'receipt': {'ok': True, 'count': 3}},
                         {'capability': 'shelf.take', 'args': {'shelf': 'a', 'quantity': 2},
                          'receipt': {'ok': False, 'code': 'protected', 'effects': 'none'}}]}
        fallback = {**protected, 'id': 'case-fallback', 'calls': self.run_body(EXTENDED, World(a=1))['calls']}
        with self.assertRaises(ProcedureRejected) as rejected:
            self.library.promote('shelf.move', revision['contract_digest'], 1, protection=[protected, fallback])
        self.assertEqual((rejected.exception.code, rejected.exception.detail['case']),
                         ('protection_failed', 'case-fallback'))
        self.assertEqual(self.stored()[0]['status'], 'candidate')
        promoted = self.library.promote('shelf.move', revision['contract_digest'], 1, protection=[protected])
        self.assertEqual((promoted['status'], promoted['promoted_at']), ('promoted', 1000.0))
        with self.assertRaises(ProcedureRejected) as rejected:
            self.library.promote('shelf.move', revision['contract_digest'], 1)
        self.assertEqual(rejected.exception.code, 'not_candidate')

        fleet = ProcedureLibrary(self.path, self.programs, origin='agent-b')
        offered = fleet.find('shelf.move', scopes=SCOPES)
        self.assertEqual([(item['version'], item['status']) for item in offered], [(1, 'promoted')])
        with self.assertRaises(ProcedureRejected) as rejected:
            fleet.instantiate(offered[0], {'quantity': 0})
        self.assertEqual(rejected.exception.code, 'invalid_parameters')
        program = fleet.instantiate(offered[0], {'quantity': 3})
        world = World(a=0)
        envelope = self.programs.envelope(program, parameters={'quantity': 3}, scopes=SCOPES,
                                          bindings={'ledger': 'ledger-b'})
        results = {}
        for _ in range(16):
            step = self.programs.operation.next_step(SimpleNamespace(
                inputs=MappingProxyType(envelope), results=MappingProxyType(dict(results)), origin_run_id='run-new'))
            if isinstance(step, CompleteOperation):
                break
            results[step.key] = world.call(step.tool_name, dict(step.args))
        self.assertEqual(json.loads(step.output)['status'], 'achieved')
        self.assertEqual(world.shelves, {'a': 0, 'b': 2, 'out': 3})

    def test_retirement_keeps_history_and_a_changed_capability_revision_withholds_reuse(self):
        revision = self.library.record(contract(), BODY, self.run_body(BODY, World()))
        changed = ProcedureLibrary(self.path, TypedPrograms(registry(take_revision='2')), origin='agent-a')
        self.assertEqual(changed.find('shelf.move', scopes=SCOPES), [])
        self.assertEqual(len(self.library.find('shelf.move', scopes=SCOPES)), 1)
        retired = self.library.retire('shelf.move', revision['contract_digest'], 1, 'superseded by a safer route')
        self.assertEqual((retired['status'], retired['retired']['reason']), ('retired', 'superseded by a safer route'))
        self.assertEqual(self.library.find('shelf.move', scopes=SCOPES), [])
        self.assertEqual([item['id'] for item in self.stored()[0]['evidence']], ['run-a'])
        readmitted = self.library.record(contract(), BODY, self.run_body(BODY, World(), identifier='run-c'))
        self.assertEqual((readmitted['version'], readmitted['status']), (2, 'candidate'))

    def test_failed_trials_are_kept_apart_from_evidence(self):
        revision = self.library.record(contract(), BODY, self.run_body(BODY, World()))
        failed = self.run_body(BODY, World(a=1), identifier='run-failed')
        self.assertEqual(failed['status'], 'blocked')
        kept = self.library.record_failure('shelf.move', revision['contract_digest'], 1, failed)
        self.assertEqual(([item['id'] for item in kept['evidence']], [item['id'] for item in kept['failures']]),
                         (['run-a'], ['run-failed']))
        with self.assertRaises(ProcedureRejected):
            self.library.record_failure('shelf.move', revision['contract_digest'], 1, self.run_body(BODY, World()))
        with self.assertRaises(ProcedureRejected) as rejected:
            self.library.record_failure('shelf.move', 'f' * 64, 1, failed)
        self.assertEqual(rejected.exception.code, 'unknown_revision')


if __name__ == '__main__':
    unittest.main()
