"""Acceptance of the procedure library through its public surface only.

Every run here is driven by the pure ``TypedPrograms`` staged operation against
an in-memory key/value world, with checkpoints kept in a JSON file and a fresh
interpreter per stage, so a recording always comes from a durable, resumed run.
No network, no model, no runtime store.

``TRUSTED_RUNS`` stands in for the host's authorized run store: only runs the
fixture actually drove are entered, and the library's injected verifier answers
from it. A recording that merely replays is not in it.
"""
import json

import pytest

from openagent_core.operations import CompleteOperation, OperationState, ToolStep
from openagent_core.procedures import (ProcedureContract, ProcedureLibrary, ProcedureRejected,
                                       recording_digest, recording_from_run)
from openagent_core.programs import ProgramCapabilities, ProgramCapability, TypedPrograms


FAMILY = 'kv.set'
BASE_SCOPES = ('kv.read', 'kv.write')
KEY_VALUE = {'type': 'object', 'required': ['key', 'value'],
             'properties': {'key': {'type': 'string'}, 'value': {'type': 'string'}}}
WRITE_ARGS = {'key': {'$input': 'key'}, 'value': {'$input': 'value'}}

BODY_V1 = {'objective': 'Set one key', 'steps': [
    {'id': 'w', 'do': 'call', 'capability': 'kv.write', 'args': WRITE_ARGS}]}
# Compatible extension: same contract, additionally recovers from a typed conflict.
BODY_V2 = {'objective': 'Set one key', 'steps': [
    {'id': 'w', 'do': 'call', 'capability': 'kv.write', 'args': WRITE_ARGS,
     'on': {'conflict': [{'id': 'again', 'do': 'call', 'capability': 'kv.write', 'args': WRITE_ARGS}]}}]}
# A different body that forgets the conflict branch again.
BODY_REGRESSED = {'objective': 'Set one key', 'steps': [
    {'id': 'put', 'do': 'call', 'capability': 'kv.write', 'args': WRITE_ARGS}]}
BODY_WIDER = {'objective': 'Set one key', 'steps': [
    {'id': 'drop', 'do': 'call', 'capability': 'kv.delete', 'args': {'key': {'$input': 'key'}}},
    {'id': 'w', 'do': 'call', 'capability': 'kv.write', 'args': WRITE_ARGS}]}


TRUSTED_RUNS = {}


@pytest.fixture(autouse=True)
def empty_run_store():
    TRUSTED_RUNS.clear()


def verify_evidence(claim):
    """The host's answer: this origin ran this id under this contract with exactly these calls."""
    return TRUSTED_RUNS.get((claim['origin'], claim['run_id'])) == (claim['run_digest'], claim['contract_digest'])


def make_programs(write_revision='1'):
    return TypedPrograms(ProgramCapabilities([
        ProgramCapability('kv.read', 'kv', 'read', {'type': 'object', 'required': ['key']}, scopes=('kv.read',)),
        ProgramCapability('kv.write', 'kv', 'write', KEY_VALUE, effect='write', idempotent=True,
                          idempotency_argument='request_id', scopes=('kv.write',), revision=write_revision,
                          outcomes=('conflict',), retryable_outcomes=('conflict',)),
        ProgramCapability('kv.delete', 'kv', 'delete', {'type': 'object', 'required': ['key']}, effect='write',
                          scopes=('kv.admin',)),
    ]))


def make_contract(scopes=BASE_SCOPES, extra_capabilities=()):
    capabilities = {'kv.read': '1', 'kv.write': '1', **{name: '1' for name in extra_capabilities}}
    return ProcedureContract(
        FAMILY, parameters=KEY_VALUE, scopes=tuple(scopes), capabilities=capabilities,
        postcondition={'capability': 'kv.read', 'args': {'key': {'$input': 'key'}},
                       'expect': {'path': 'value', 'op': 'eq', 'value': {'$input': 'value'}}},
        failures=('conflict',))


class World:
    """An in-memory store whose write honors its idempotency key."""

    def __init__(self, contended=()):
        self.store, self.applied, self.contended = {}, {}, set(contended)
        self.writes = self.deletes = 0

    def call(self, tool, args):
        if tool == 'read':
            return {'ok': True, 'value': self.store.get(args['key'])}
        if tool == 'delete':
            self.deletes += 1
            self.store.pop(args['key'], None)
            return {'ok': True}
        request = args['request_id']
        if request in self.applied:
            return self.applied[request]
        if args['key'] in self.contended:
            self.contended.discard(args['key'])
            return {'ok': False, 'code': 'conflict', 'effects': 'none'}
        self.writes += 1
        self.store[args['key']] = args['value']
        self.applied[request] = {'ok': True, 'key': args['key']}
        return self.applied[request]


def run(tmp_path, name, body, contract, parameters, world, *, lose_first_checkpoint=False):
    """Drive one program to its report with file checkpoints and a fresh interpreter per stage."""
    programs = make_programs()
    program = {**body, 'postcondition': contract.snapshot()['postcondition']}
    envelope = programs.envelope(program, parameters=parameters, scopes=contract.scopes)
    checkpoints = tmp_path / f'{name}.checkpoints.json'
    checkpoints.write_text('{}', encoding='utf-8')
    for _ in range(32):
        results = json.loads(checkpoints.read_text(encoding='utf-8'))
        step = make_programs().operation.next_step(OperationState(
            origin_run_id=name, run_id=name, session_id='acceptance', inputs=envelope, results=results,
            result_run_ids={}))
        if isinstance(step, CompleteOperation):
            return envelope, results, json.loads(step.output)
        assert isinstance(step, ToolStep), step
        output = world.call(step.tool_name, dict(step.args))
        if lose_first_checkpoint:  # the process died after the effect and before the checkpoint
            lose_first_checkpoint = False
            continue
        results[step.key] = output
        checkpoints.write_text(json.dumps(results), encoding='utf-8')
    raise AssertionError('The program did not conclude')


def recorded(tmp_path, name, body, contract, parameters, world=None, **options):
    world = World() if world is None else world
    envelope, results, report = run(tmp_path, name, body, contract, parameters, world, **options)
    assert report['status'] == 'achieved', report
    recording = recording_from_run(make_programs(), envelope, results, identifier=name, origin='host-a', at=1.0)
    TRUSTED_RUNS['host-a', name] = (recording_digest(recording), contract.digest)
    return recording


def library(tmp_path, origin='host-a', programs=None):
    return ProcedureLibrary(tmp_path / 'library' / 'procedures.json', programs or make_programs(), origin=origin,
                            now=lambda: 100.0, verify_evidence=verify_evidence)


def seed(tmp_path):
    """v1 promoted on a plain run; v2 promoted on a conflict run, a plain run and v1's run."""
    contract, catalog = make_contract(), library(tmp_path)
    first = recorded(tmp_path, 'run-1', BODY_V1, contract, {'key': 'a', 'value': '1'})
    catalog.record(contract, BODY_V1, first)
    catalog.promote(FAMILY, contract.digest, 1)
    conflict = recorded(tmp_path, 'run-2', BODY_V2, contract, {'key': 'b', 'value': '2'}, World(contended={'b'}))
    catalog.record(contract, BODY_V2, conflict)
    plain = recorded(tmp_path, 'run-3', BODY_V2, contract, {'key': 'c', 'value': '3'})
    catalog.record(contract, BODY_V2, plain)
    catalog.promote(FAMILY, contract.digest, 2,
                    protection=[{**first, 'expect': 'achieved', 'forbidden': ['kv.delete']}])
    return contract, catalog, {'first': first, 'conflict': conflict, 'plain': plain}


def rejected(code, action):
    with pytest.raises(ProcedureRejected) as caught:
        action()
    assert caught.value.code == code, (caught.value.code, caught.value.detail)
    return caught.value


def test_durable_run_is_recorded_and_replays_without_io(tmp_path):
    contract, world = make_contract(), World()
    evidence = recorded(tmp_path, 'run-1', BODY_V1, contract, {'key': 'a', 'value': '1'}, world,
                        lose_first_checkpoint=True)
    # The write stage was issued twice across the lost checkpoint and applied once.
    assert world.writes == 1 and world.store == {'a': '1'}
    assert evidence['status'] == 'achieved' and evidence['parameters'] == {'key': 'a', 'value': '1'}
    assert [call['capability'] for call in evidence['calls']] == ['kv.write', 'kv.read']
    assert all('request_id' not in call['args'] for call in evidence['calls'])

    catalog = library(tmp_path)
    revision = catalog.record(contract, BODY_V1, evidence)
    assert (revision['version'], revision['status'], revision['parent']) == (1, 'candidate', None)
    assert revision['contract_digest'] == contract.digest
    assert [item['id'] for item in revision['evidence']] == ['run-1']

    replayed = catalog.replay(contract, BODY_V1, evidence)
    assert replayed == {'status': 'achieved', 'code': None, 'step': None, 'capabilities': ['kv.write', 'kv.read']}
    assert world.writes == 1  # replay touched nothing

    # Recording the same run again adds no revision and no duplicate evidence.
    again = catalog.record(contract, BODY_V1, evidence)
    assert again['version'] == 1 and len(again['evidence']) == 1
    # A recording whose postcondition was not read back is not evidence.
    unread = {**evidence, 'id': 'run-unread', 'calls': evidence['calls'][:1]}
    assert rejected('unverified_evidence', lambda: catalog.record(contract, BODY_V1, unread)).detail['status'] == 'diverged'


def test_compatible_extension_is_promoted_on_prior_and_new_runs(tmp_path):
    contract, catalog, runs = seed(tmp_path)
    assert [call['capability'] for call in runs['conflict']['calls']] == ['kv.write', 'kv.write', 'kv.read']
    assert runs['conflict']['calls'][0]['receipt']['code'] == 'conflict'

    offered = catalog.find(FAMILY, scopes=BASE_SCOPES)
    assert [(item['version'], item['status']) for item in offered] == [(2, 'promoted'), (1, 'promoted')]
    extension, original = offered
    assert extension['contract_digest'] == original['contract_digest'] == contract.digest
    assert extension['parent'] == {'contract_digest': contract.digest, 'version': 1}
    assert extension['promoted_at'] == 100.0
    assert [item['id'] for item in extension['evidence']] == ['run-2', 'run-3']
    assert [item['id'] for item in original['evidence']] == ['run-1']
    # The extension passes the prior version's run and both of its own.
    for evidence in runs.values():
        assert catalog.replay(contract, extension['body'], evidence)['status'] == 'achieved'
    # The original could not have handled the new scenario.
    assert catalog.replay(contract, original['body'], runs['conflict'])['code'] == 'conflict'
    rejected('not_candidate', lambda: catalog.promote(FAMILY, contract.digest, 2))


def test_promoted_view_survives_restart_for_another_origin(tmp_path):
    contract, _, runs = seed(tmp_path)
    stored = json.loads((tmp_path / 'library' / 'procedures.json').read_text(encoding='utf-8'))
    assert stored['api'] == 1 and len(stored['revisions']) == 2
    assert not (tmp_path / 'library' / 'procedures.json.lock').exists()

    restarted = library(tmp_path, origin='host-b')  # new registry, new interpreter, another runtime
    offered = restarted.find(FAMILY, scopes=BASE_SCOPES)
    assert [(item['version'], item['status'], item['origin']) for item in offered] == [
        (2, 'promoted', 'host-a'), (1, 'promoted', 'host-a')]
    assert offered[0]['evidence'] == [runs['conflict'], runs['plain']]
    for evidence in offered[0]['evidence']:
        assert restarted.replay(contract, offered[0]['body'], evidence)['status'] == 'achieved'

    # Reuse reads the world again under the current authorization.
    program = restarted.instantiate(offered[0], {'key': 'z', 'value': '9'})
    world = World(contended={'z'})
    _, _, report = run(tmp_path, 'reuse', {key: program[key] for key in ('objective', 'steps', 'on_undeclared')},
                       ProcedureContract.restore(offered[0]['contract']), {'key': 'z', 'value': '9'}, world)
    assert report['status'] == 'achieved' and world.store == {'z': '9'}
    rejected('invalid_parameters', lambda: restarted.instantiate(offered[0], {'key': 'z'}))

    # Nothing is offered outside the granted scopes or after a pinned capability changed.
    assert restarted.find(FAMILY, scopes=('kv.read',)) == []
    assert restarted.find('kv.other', scopes=BASE_SCOPES) == []
    assert library(tmp_path, origin='host-b', programs=make_programs('2')).find(FAMILY, scopes=BASE_SCOPES) == []


def test_candidate_failing_an_earlier_scenario_is_rejected(tmp_path):
    contract, catalog, _ = seed(tmp_path)
    before = (tmp_path / 'library' / 'procedures.json').read_text(encoding='utf-8')
    fresh = recorded(tmp_path, 'run-4', BODY_REGRESSED, contract, {'key': 'd', 'value': '4'})
    error = rejected('regression', lambda: catalog.record(contract, BODY_REGRESSED, fresh))
    assert error.detail['evidence'] == 'run-2' and error.detail['code'] == 'conflict'
    assert error.detail['status'] == 'blocked'
    assert (tmp_path / 'library' / 'procedures.json').read_text(encoding='utf-8') == before
    assert not (tmp_path / 'library' / 'procedures.json.lock').exists()

    # A protection case rejects promotion the same way and leaves the candidate a candidate.
    other, catalog_b = make_contract(), library(tmp_path / 'b')
    catalog_b.record(other, BODY_V1, recorded(tmp_path, 'run-5', BODY_V1, other, {'key': 'e', 'value': '5'}))
    conflict = recorded(tmp_path, 'run-6', BODY_V2, other, {'key': 'f', 'value': '6'}, World(contended={'f'}))
    failed = rejected('protection_failed', lambda: catalog_b.promote(
        FAMILY, other.digest, 1, protection=[{**conflict, 'expect': 'achieved'}]))
    assert failed.detail['case'] == 'run-6'
    assert catalog_b.find(FAMILY, scopes=BASE_SCOPES)[0]['status'] == 'candidate'


def test_candidate_with_wider_permissions_is_never_promoted(tmp_path):
    contract, catalog, _ = seed(tmp_path)
    wide_scopes = BASE_SCOPES + ('kv.admin',)
    wider = make_contract(wide_scopes, extra_capabilities=('kv.delete',))
    assert wider.digest != contract.digest

    # Inside the original contract the body cannot even name the wider capability.
    evidence = recorded(tmp_path, 'run-7', BODY_WIDER, wider, {'key': 'g', 'value': '7'})
    denied = rejected('invalid_body', lambda: catalog.record(
        make_contract(extra_capabilities=('kv.delete',)), BODY_WIDER, evidence))
    assert denied.detail['code'] == 'scope_denied'
    rejected('unknown_parent', lambda: catalog.record(
        wider, BODY_WIDER, evidence, variant_of={'contract_digest': contract.digest, 'version': 9}))

    variant = catalog.record(wider, BODY_WIDER, evidence, variant_of={'contract_digest': contract.digest, 'version': 2})
    assert (variant['version'], variant['status']) == (1, 'candidate')
    assert variant['parent'] == {'contract_digest': contract.digest, 'version': 2}
    rejected('widens_permissions', lambda: catalog.promote(FAMILY, wider.digest, 1))

    # It stays a private candidate; the parent lineage is intact.
    own = catalog.find(FAMILY, scopes=wide_scopes)
    assert [(item['contract_digest'] == wider.digest, item['status']) for item in own] == [
        (False, 'promoted'), (False, 'promoted'), (True, 'candidate')]
    assert all(item['contract_digest'] == contract.digest for item in catalog.find(FAMILY, scopes=BASE_SCOPES))
    foreign = library(tmp_path, origin='host-b').find(FAMILY, scopes=wide_scopes)
    assert [item['version'] for item in foreign] == [2, 1]
    assert all(item['contract_digest'] == contract.digest for item in foreign)


def test_revision_origin_is_the_library_identity_not_the_evidence_claim(tmp_path):
    contract = make_contract()
    evidence = recorded(tmp_path, 'run-1', BODY_V1, contract, {'key': 'a', 'value': '1'})
    forged = {**evidence, 'origin': 'host-b'}
    revision = library(tmp_path, origin='host-a').record(contract, BODY_V1, forged)
    assert revision['origin'] == 'host-a' and revision['evidence'][0]['origin'] == 'host-b'
    # The claim inside the evidence does not make the candidate visible to that origin.
    assert library(tmp_path, origin='host-b').find(FAMILY, scopes=BASE_SCOPES) == []
    assert [item['origin'] for item in library(tmp_path, origin='host-a').find(FAMILY, scopes=BASE_SCOPES)] == ['host-a']
    with pytest.raises(ValueError):
        ProcedureLibrary(tmp_path / 'x.json', make_programs(), origin='not a bounded identity')


def test_fabricated_evidence_is_not_admitted(tmp_path):
    contract = make_contract()
    fabricated = {'id': 'never-ran', 'origin': 'host-a', 'status': 'achieved', 'parameters': {'key': 'a', 'value': '1'},
                  'calls': [{'capability': 'kv.write', 'args': {'key': 'a', 'value': '1'}, 'receipt': {'ok': True}},
                            {'capability': 'kv.read', 'args': {'key': 'a'}, 'receipt': {'ok': True, 'value': '1'}}]}
    assert library(tmp_path).replay(contract, BODY_V1, fabricated)['status'] == 'achieved'  # replays, proves nothing
    rejected('unauthenticated_evidence', lambda: library(tmp_path).record(contract, BODY_V1, fabricated))
    # Without a host verifier nothing is admitted, not even a real run.
    real = recorded(tmp_path, 'run-1', BODY_V1, contract, {'key': 'a', 'value': '1'})
    bare = ProcedureLibrary(tmp_path / 'library' / 'procedures.json', make_programs(), origin='host-a')
    rejected('unauthenticated_evidence', lambda: bare.record(contract, BODY_V1, real))
    # A real run altered after the fact no longer matches its proof.
    altered = {**real, 'at': 2.0}
    rejected('unauthenticated_evidence', lambda: library(tmp_path).record(contract, BODY_V1, altered))
    assert not (tmp_path / 'library' / 'procedures.json').exists()


def test_template_check_uses_declared_names_and_actual_parameters_fail_closed(tmp_path):
    contract, catalog = make_contract(), library(tmp_path)
    # The template is checked against the declared names alone: an undeclared $input is refused
    # before any evidence is read, and the check itself yields nothing that could run.
    stray = {'objective': 'Set one key', 'steps': [
        {'id': 'w', 'do': 'call', 'capability': 'kv.write', 'args': {'key': {'$input': 'key'}, 'value': {'$input': 'other'}}}]}
    evidence = recorded(tmp_path, 'run-1', BODY_V1, contract, {'key': 'a', 'value': '1'})
    denied = rejected('invalid_body', lambda: catalog.record(contract, stray, evidence))
    assert denied.detail == {'code': 'invalid_reference', 'path': 'steps[0].args'}
    template = catalog._template(contract, BODY_V1)
    assert set(template) == {'objective', 'steps', 'postcondition', 'on_undeclared'}
    with pytest.raises(PermissionError):  # not even a pinned envelope of it selects itself
        catalog.programs.select(type('Request', (), {'input': catalog.programs.request_input(catalog.programs.envelope(
            template, parameters={'key': 'a', 'value': '1'}, scopes=BASE_SCOPES))})(), None)
    state = OperationState(origin_run_id='t', run_id='t', session_id='acceptance', inputs=template, results={},
                           result_run_ids={})
    report = json.loads(make_programs().operation.next_step(state).output)
    assert (report['status'], report['code']) == ('blocked', 'program_invalid')

    # Actual parameters come from the recording or the instantiation; an undeclared name is refused.
    extra = {**evidence, 'parameters': {**evidence['parameters'], 'other': 'x'}}
    assert rejected('invalid_parameters', lambda: catalog.replay(contract, BODY_V1, extra)).detail == ['other']
    rejected('invalid_parameters', lambda: catalog.record(contract, BODY_V1, extra))
    assert not (tmp_path / 'library' / 'procedures.json').exists()
    # A recording that lacks a parameter the body reads is still not a valid run of it.
    short = {**evidence, 'parameters': {'key': 'a'}}
    assert rejected('invalid_body', lambda: catalog.replay(contract, BODY_V1, short)).detail['code'] == 'invalid_reference'

    revision = catalog.record(contract, BODY_V1, evidence)
    rejected('invalid_parameters', lambda: catalog.instantiate(revision, {'key': 'z', 'value': '9', 'other': 'x'}))
    assert catalog.instantiate(revision, {'key': 'z', 'value': '9'})['steps'] == revision['body']['steps']


def test_foreign_origin_cannot_promote_a_candidate(tmp_path):
    contract = make_contract()
    library(tmp_path, origin='host-a').record(
        contract, BODY_V1, recorded(tmp_path, 'run-1', BODY_V1, contract, {'key': 'a', 'value': '1'}))
    stored = tmp_path / 'library' / 'procedures.json'
    before, foreign = stored.read_text(encoding='utf-8'), library(tmp_path, origin='host-b')
    rejected('foreign_origin', lambda: foreign.promote(FAMILY, contract.digest, 1))
    rejected('foreign_origin', lambda: foreign.retire(FAMILY, contract.digest, 1, 'not mine'))
    assert stored.read_text(encoding='utf-8') == before
    # An explicit host policy for this exact promotion is the only way across origins.
    trusted = ProcedureLibrary(stored, make_programs(), origin='host-b', authorize_foreign=lambda claim: (
        claim['intent'], claim['origin'], claim['owner']) == ('promote', 'host-b', 'host-a'))
    rejected('foreign_origin', lambda: trusted.retire(FAMILY, contract.digest, 1, 'not mine'))
    assert trusted.promote(FAMILY, contract.digest, 1)['status'] == 'promoted'
    assert [item['origin'] for item in foreign.find(FAMILY, scopes=BASE_SCOPES)] == ['host-a']
