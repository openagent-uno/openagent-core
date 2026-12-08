"""Versioned procedures: reusable typed-program bodies admitted on evidence.

A procedure is a program body stored with the contract it was verified
against: goal family, parameter schema, permission scopes, capability
revisions, postcondition, invariants and failure taxonomy. Versioning is a
mechanical rule on the contract digest, never a model judgment:

- same contract and same body: the existing revision gains evidence;
- same contract and a different body: the next version, admitted only when
  every verified recording of the previous version still replays as achieved;
- a different contract: a variant with a pointer to its parent, which stays
  intact.

Replay uses ``TypedPrograms.simulate``: the same pure interpreter that runs a
program, fed with recorded receipts. It performs no I/O and consults no model.
The library is one JSON file with atomic replacement, so several runtimes can
share a catalog; conversational memory and situated facts do not belong here.

Replay proves what a body would do against a recording; it does not prove the
recording ever happened. Provenance is a separate, host-owned decision:

- ``verify_evidence`` is asked before any recording is stored. It receives a
  claim binding the intent, the library origin, the revision (family, contract
  digest, body digest) and the run (``run_id``, ``run_digest``). The host
  answers from its own authorized store: look the run up by origin and id,
  rebuild the recording from the durable inputs and checkpoints with
  ``recording_from_run``, and return ``True`` only when ``recording_digest``
  of that equals ``run_digest`` and the run executed this contract and body.
- ``authorize_foreign`` is asked before one origin changes a revision another
  origin recorded (add evidence, record a failure, promote, retire).

Both are fail-closed: absent, raising, or returning anything but ``True``
rejects, and nothing is persisted. Reading promoted revisions stays shared.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import tempfile
import time
from typing import Any, Callable, Iterable, Mapping

from .contracts import canonical_json
from .programs import ProgramError, TypedPrograms


PROCEDURE_API_VERSION = 1
_FAMILY = re.compile(r'[A-Za-z0-9_.:-]{1,80}')
_TEXT = re.compile(r'[A-Za-z0-9_.:-]{1,120}')
_MAX_REVISIONS = 512
_MAX_EVIDENCE = 8
_MAX_FAILURES = 8
_MAX_CALLS = 240
_MAX_EVIDENCE_BYTES = 256 * 1024


class ProcedureRejected(ValueError):
    """The library refused a body, promotion or recording; ``code`` says why."""

    def __init__(self, code: str, message: str, detail: Any = None):
        super().__init__(message)
        self.code = code
        self.detail = detail


@dataclass(frozen=True, slots=True)
class ProcedureContract:
    """What a procedure promises and needs, independent of how its body does it."""

    family: str
    parameters: Mapping[str, Any] = field(default_factory=dict)
    scopes: tuple[str, ...] = ()
    capabilities: Mapping[str, str] = field(default_factory=dict)
    postcondition: Mapping[str, Any] | None = None
    invariants: tuple[str, ...] = ()
    failures: tuple[str, ...] = ()
    observations: tuple[str, ...] = ()

    def __post_init__(self):
        if not isinstance(self.family, str) or not _FAMILY.fullmatch(self.family):
            raise ValueError('A procedure requires a bounded goal family')
        if not isinstance(self.parameters, Mapping) or not isinstance(self.capabilities, Mapping):
            raise TypeError('Procedure parameters and capability revisions are JSON objects')
        for group in (self.scopes, self.invariants, self.failures, self.observations):
            if not isinstance(group, tuple) or any(not isinstance(item, str) or not _TEXT.fullmatch(item)
                                                   for item in group):
                raise ValueError('Procedure collections are tuples of bounded names')
        if any(not isinstance(name, str) or not isinstance(revision, str)
               for name, revision in self.capabilities.items()):
            raise ValueError('Capability revisions map names to revisions')
        if self.postcondition is not None and not isinstance(self.postcondition, Mapping):
            raise TypeError('A postcondition is program data')

    def snapshot(self) -> dict[str, Any]:
        return json.loads(canonical_json({
            'family': self.family, 'parameters': dict(self.parameters), 'scopes': sorted(set(self.scopes)),
            'capabilities': dict(self.capabilities),
            'postcondition': dict(self.postcondition) if self.postcondition is not None else None,
            'invariants': sorted(set(self.invariants)), 'failures': sorted(set(self.failures)),
            'observations': sorted(set(self.observations)),
        }))

    @property
    def digest(self) -> str:
        return sha256(canonical_json(self.snapshot()).encode()).hexdigest()

    @classmethod
    def restore(cls, value: Mapping[str, Any]) -> ProcedureContract:
        return cls(value['family'], value.get('parameters') or {}, tuple(value.get('scopes') or ()),
                   value.get('capabilities') or {}, value.get('postcondition'),
                   tuple(value.get('invariants') or ()), tuple(value.get('failures') or ()),
                   tuple(value.get('observations') or ()))


def _digest(value: Any) -> str:
    return sha256(canonical_json(value).encode()).hexdigest()


def _recording(value: Mapping[str, Any]) -> dict[str, Any]:
    """Validate one recorded execution: identity, parameters, calls and outcome."""
    if not isinstance(value, Mapping):
        raise ProcedureRejected('invalid_evidence', 'A recording is a JSON object')
    identifier, calls = value.get('id'), value.get('calls')
    if not isinstance(identifier, str) or not _TEXT.fullmatch(identifier):
        raise ProcedureRejected('invalid_evidence', 'A recording requires a bounded identifier')
    if not isinstance(calls, list) or len(calls) > _MAX_CALLS or any(
            not isinstance(call, Mapping) or not isinstance(call.get('capability'), str)
            or not isinstance(call.get('args'), Mapping) for call in calls):
        raise ProcedureRejected('invalid_evidence', 'A recording lists its capability calls')
    try:
        recording = json.loads(canonical_json({
            'id': identifier, 'at': value.get('at'), 'origin': value.get('origin'),
            'parameters': dict(value.get('parameters') or {}), 'status': value.get('status'),
            'calls': [{'capability': call['capability'], 'args': dict(call['args']),
                       'receipt': call.get('receipt')} for call in calls],
        }))
    except (TypeError, ValueError):
        raise ProcedureRejected('invalid_evidence', 'A recording is JSON data') from None
    if len(canonical_json(recording).encode()) > _MAX_EVIDENCE_BYTES:
        raise ProcedureRejected('invalid_evidence', 'A recording exceeds its byte limit')
    return recording


def recording_from_run(programs: TypedPrograms, inputs: Mapping[str, Any], results: Mapping[str, Any], *,
                       identifier: str, origin: str, at: float | None = None) -> dict[str, Any]:
    """Build a recording from a finished program run's inputs and checkpoints."""
    observed = programs.trace(inputs, results)
    report = observed['report'] or {}
    return _recording({
        'id': identifier, 'at': time.time() if at is None else at, 'origin': origin,
        'parameters': dict(inputs.get('parameters') or {}), 'status': report.get('status'),
        'calls': [{'capability': call['capability'], 'args': call['args'], 'receipt': call['receipt']}
                  for call in observed['trace']],
    })


def recording_digest(recording: Mapping[str, Any]) -> str:
    """The digest a host proves a run by: identity, time, parameters, calls and outcome.

    The recording's own ``origin`` field is an unauthenticated label and is
    left out; provenance is the origin of the library that submits it.
    """
    normalized = _recording(recording)
    normalized.pop('origin', None)
    return _digest(normalized)


def _oracle(recording: Mapping[str, Any]) -> Callable[[str, Mapping[str, Any], str], Any]:
    """Answer each exact call from the recording, in recorded order per call."""
    queues: dict[str, list[Any]] = {}
    for call in recording['calls']:
        queues.setdefault(_digest([call['capability'], call['args']]), []).append(call['receipt'])

    def answer(capability: str, arguments: Mapping[str, Any], key: str) -> Any:
        queue = queues.get(_digest([capability, dict(arguments)]))
        if not queue:
            return None
        return queue.pop(0) if len(queue) > 1 else queue[0]

    return answer


class ProcedureLibrary:
    """A shared catalog of procedure revisions and the evidence behind them."""

    def __init__(self, path: str | os.PathLike[str], programs: TypedPrograms, *, origin: str,
                 now: Callable[[], float] = time.time,
                 verify_evidence: Callable[[Mapping[str, Any]], bool] | None = None,
                 authorize_foreign: Callable[[Mapping[str, Any]], bool] | None = None):
        if not isinstance(programs, TypedPrograms):
            raise TypeError('The library replays evidence through typed programs')
        if not isinstance(origin, str) or not _TEXT.fullmatch(origin):
            raise ValueError('The library requires a bounded origin identity')
        if any(hook is not None and not callable(hook) for hook in (verify_evidence, authorize_foreign)):
            raise TypeError('Trust decisions are host callables')
        self.path = Path(path)
        self.programs = programs
        self.origin = origin
        self.now = now
        self.verify_evidence = verify_evidence
        self.authorize_foreign = authorize_foreign

    # ---- trust ----------------------------------------------------------

    @staticmethod
    def _trusted(decide: Callable[[Mapping[str, Any]], bool] | None, claim: Mapping[str, Any]) -> bool:
        """Fail closed: no decider, an error, or anything but ``True`` is a refusal."""
        if decide is None:
            return False
        try:
            return decide(json.loads(canonical_json(claim))) is True
        except Exception:
            return False

    def _authenticate(self, intent: str, recording: Mapping[str, Any], family: str, contract_digest: str,
                      body_digest: str) -> None:
        """Require the host to vouch that this recording is a real run of this revision."""
        claim = {'intent': intent, 'origin': self.origin, 'family': family, 'contract_digest': contract_digest,
                 'body_digest': body_digest, 'run_id': recording['id'], 'run_digest': recording_digest(recording)}
        if not self._trusted(self.verify_evidence, claim):
            raise ProcedureRejected('unauthenticated_evidence',
                                    'The host did not verify this recording as a run of this revision',
                                    {'id': recording['id'], 'intent': intent})

    def _own(self, intent: str, revision: Mapping[str, Any]) -> None:
        """Only the recording origin changes a revision, unless the host authorizes it."""
        if revision['origin'] == self.origin:
            return
        claim = {'intent': intent, 'origin': self.origin, 'owner': revision['origin'], 'family': revision['family'],
                 'contract_digest': revision['contract_digest'], 'version': revision['version'],
                 'body_digest': revision['body_digest'], 'status': revision['status']}
        if not self._trusted(self.authorize_foreign, claim):
            raise ProcedureRejected('foreign_origin', 'Another origin recorded this revision', {'intent': intent})

    def _visible(self, revision: Mapping[str, Any]) -> bool:
        return revision['origin'] == self.origin or revision['status'] == 'promoted'

    # ---- storage --------------------------------------------------------

    def _load(self) -> list[dict[str, Any]]:
        try:
            data = json.loads(self.path.read_text(encoding='utf-8'))
        except FileNotFoundError:
            return []
        if not isinstance(data, dict) or data.get('api') != PROCEDURE_API_VERSION \
                or not isinstance(data.get('revisions'), list):
            raise ProcedureRejected('invalid_library', 'The procedure library is not this API version')
        return data['revisions']

    def _save(self, revisions: list[dict[str, Any]]) -> None:
        if len(revisions) > _MAX_REVISIONS:
            raise ProcedureRejected('library_full', 'The procedure library reached its revision limit')
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = canonical_json({'api': PROCEDURE_API_VERSION, 'revisions': revisions})
        handle, temporary = tempfile.mkstemp(prefix=self.path.name + '.', dir=str(self.path.parent))
        try:
            with os.fdopen(handle, 'w', encoding='utf-8') as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.chmod(temporary, 0o600)
            os.replace(temporary, self.path)
        except BaseException:
            try:
                os.unlink(temporary)
            except OSError:
                pass
            raise

    def _locked(self, change: Callable[[list[dict[str, Any]]], Any]) -> Any:
        """Serialize writers across processes with an exclusive lock file."""
        lock = self.path.with_name(self.path.name + '.lock')
        self.path.parent.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + 10
        while True:
            try:
                descriptor = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                break
            except FileExistsError:
                try:
                    if time.time() - lock.stat().st_mtime > 30:
                        lock.unlink()
                        continue
                except OSError:
                    continue
                if time.monotonic() > deadline:
                    raise ProcedureRejected('library_busy', 'Another writer holds the procedure library') from None
                time.sleep(0.05)
        try:
            os.close(descriptor)
            revisions = self._load()
            result = change(revisions)
            self._save(revisions)
            return result
        finally:
            try:
                lock.unlink()
            except OSError:
                pass

    # ---- validation and replay ------------------------------------------

    def _bindings(self) -> dict[str, Any]:
        return {name: '' for capability in self.programs.capabilities for name in capability.bound_arguments}

    def _program(self, contract: ProcedureContract, body: Mapping[str, Any]) -> dict[str, Any]:
        if not isinstance(body, Mapping) or set(body) - {'objective', 'steps', 'on_undeclared'}:
            raise ProcedureRejected('invalid_body', 'A procedure body holds an objective, steps and a failure policy')
        return {'objective': body.get('objective'), 'steps': body.get('steps'),
                'postcondition': contract.snapshot()['postcondition'],
                'on_undeclared': body.get('on_undeclared') or 'stop'}

    @staticmethod
    def _declared(contract: ProcedureContract) -> frozenset[str]:
        """The parameter names a contract declares: its schema properties and required names."""
        schema = contract.parameters
        properties, required = schema.get('properties') or {}, schema.get('required') or ()
        if not isinstance(properties, Mapping) or not isinstance(required, (list, tuple)):
            raise ProcedureRejected('invalid_parameters', 'A procedure contract declares its parameters by name')
        return frozenset(name for name in (*properties, *required) if isinstance(name, str))

    def _parameters(self, contract: ProcedureContract, parameters: Any) -> dict[str, Any]:
        """Concrete parameters of one run or reuse; a name the contract does not declare is refused."""
        if not isinstance(parameters, Mapping) or any(not isinstance(name, str) for name in parameters):
            raise ProcedureRejected('invalid_parameters', 'Parameters are a JSON object')
        undeclared = sorted(set(parameters) - self._declared(contract))
        if undeclared:
            raise ProcedureRejected('invalid_parameters', 'Parameters name something the procedure contract does not declare',
                                    [name[:80] for name in undeclared[:4]])
        return dict(parameters)

    def _template(self, contract: ProcedureContract, body: Mapping[str, Any]) -> dict[str, Any]:
        """Validate a body against its contract with the declared parameter names only.

        No values are invented and no envelope is built: the result is the
        normalized program, which carries no parameters, pins or budget and so
        cannot be submitted or interpreted. ``$input`` may name a declared
        parameter and nothing else.
        """
        try:
            program, _ = self.programs._program(self._program(contract, body), set(contract.scopes),
                                                self._bindings(), self._declared(contract), None)
        except ProgramError as error:
            raise ProcedureRejected('invalid_body', 'The body is not a valid program for its contract',
                                    {'code': error.code, 'path': error.path}) from None
        return program

    def _envelope(self, contract: ProcedureContract, body: Mapping[str, Any],
                  parameters: Mapping[str, Any]) -> dict[str, Any]:
        parameters = self._parameters(contract, parameters)
        try:
            return self.programs.envelope(self._program(contract, body), parameters=parameters,
                                          scopes=contract.scopes, bindings=self._bindings())
        except ProgramError as error:
            raise ProcedureRejected('invalid_body', 'The body is not a valid program for its contract',
                                    {'code': error.code, 'path': error.path}) from None

    def _used_capabilities(self, program: Mapping[str, Any]) -> set[str]:
        used: set[str] = set()

        def visit(steps):
            for node in steps:
                if name := node.get('capability'):
                    used.add(name)
                    capability = self.programs.capabilities.get(name)
                    if capability is not None and capability.settlement is not None:
                        used.add(capability.settlement.capability)
                retry = node.get('retry')
                if retry and retry.get('wait'):
                    used.add(retry['wait']['capability'])
                for name in ('then', 'else', 'body'):
                    visit(node.get(name) or ())
                for branch in (node.get('on') or {}).values():
                    visit(branch)

        visit(program['steps'])
        if program['postcondition'] is not None:
            used.add(program['postcondition']['capability'])
        return used

    def replay(self, contract: ProcedureContract, body: Mapping[str, Any],
               recording: Mapping[str, Any]) -> dict[str, Any]:
        """Re-run a body against one recording. Returns the simulated report and calls."""
        envelope = self._envelope(contract, body, recording.get('parameters') or {})
        outcome = self.programs.simulate(envelope, _oracle(recording))
        return {'status': outcome['report'].get('status'), 'code': outcome['report'].get('code'),
                'step': outcome['report'].get('step'),
                'capabilities': [call['capability'] for call in outcome['trace']]}

    def _check_contract(self, contract: ProcedureContract, body: Mapping[str, Any]) -> None:
        if contract.postcondition is None:
            raise ProcedureRejected('unverifiable', 'A procedure requires a postcondition read from the world')
        template = self._template(contract, body)
        current = self.programs.capabilities.revisions()
        for name in sorted(self._used_capabilities(template)):
            if contract.capabilities.get(name) != current.get(name):
                raise ProcedureRejected('capability_revision', 'The contract must pin the revision of every capability it uses',
                                        {'capability': name})

    # ---- the mechanical rule --------------------------------------------

    @staticmethod
    def _lineage(revisions, family: str, digest: str) -> list[dict[str, Any]]:
        return sorted((item for item in revisions if item['family'] == family and item['contract_digest'] == digest),
                      key=lambda item: item['version'])

    def record(self, contract: ProcedureContract, body: Mapping[str, Any], evidence: Mapping[str, Any], *,
               variant_of: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """Admit verified experience as a candidate revision, or add evidence to one.

        ``evidence`` must replay against ``body`` as achieved: the postcondition
        was read back, not merely acknowledged. It must then be verified by the
        host as a real run of this revision; replay alone is not provenance.
        ``variant_of`` names the parent ``{'contract_digest', 'version'}`` when
        the contract itself changed. Another origin's private candidates are
        neither extended nor used as a parent.
        """
        self._check_contract(contract, body)
        recording = _recording(evidence)
        outcome = self.replay(contract, body, recording)
        if recording.get('status') != 'achieved' or outcome['status'] != 'achieved':
            raise ProcedureRejected('unverified_evidence', 'Only a verified, replayable execution admits a procedure', outcome)
        normalized = self._envelope(contract, body, recording['parameters'])['program']
        stored_body = {'objective': normalized['objective'], 'steps': normalized['steps'],
                       'on_undeclared': normalized['on_undeclared']}
        body_digest, digest = _digest(stored_body), contract.digest
        self._authenticate('evidence', recording, contract.family, digest, body_digest)

        def change(revisions):
            lineage = self._lineage(revisions, contract.family, digest)
            visible = [item for item in lineage if self._visible(item)]
            for revision in visible:
                if revision['body_digest'] == body_digest and revision['status'] != 'retired':
                    self._own('record', revision)
                    if all(item['id'] != recording['id'] for item in revision['evidence']):
                        revision['evidence'] = (revision['evidence'] + [recording])[-_MAX_EVIDENCE:]
                    return revision
            parent = None
            if visible:
                previous = next((item for item in reversed(visible) if item['status'] != 'retired'), visible[-1])
                for earlier in previous['evidence']:
                    replayed = self.replay(contract, stored_body, earlier)
                    if replayed['status'] != 'achieved':
                        raise ProcedureRejected('regression', 'A verified recording of the previous version no longer passes',
                                                {'evidence': earlier['id'], **replayed})
                parent = {'contract_digest': digest, 'version': previous['version']}
            elif variant_of is not None:
                source = next((item for item in revisions if self._visible(item) and item['family'] == contract.family
                               and item['contract_digest'] == variant_of.get('contract_digest')
                               and item['version'] == variant_of.get('version')), None)
                if source is None:
                    raise ProcedureRejected('unknown_parent', 'The variant names an unknown parent revision')
                parent = {'contract_digest': source['contract_digest'], 'version': source['version']}
            revision = {
                'family': contract.family, 'contract': contract.snapshot(), 'contract_digest': digest,
                'version': lineage[-1]['version'] + 1 if lineage else 1, 'body': stored_body, 'body_digest': body_digest,
                'parent': parent, 'status': 'candidate', 'origin': self.origin, 'created_at': self.now(),
                'promoted_at': None, 'retired': None, 'evidence': [recording], 'failures': [],
            }
            revisions.append(revision)
            return revision

        return json.loads(canonical_json(self._locked(change)))

    def record_failure(self, family: str, contract_digest: str, version: int,
                       recording: Mapping[str, Any]) -> dict[str, Any]:
        """Keep a failed trial beside, never among, the verified evidence."""
        failed = _recording(recording)
        if failed.get('status') == 'achieved':
            raise ProcedureRejected('invalid_evidence', 'A verified execution is evidence, not a failure')

        def change(revisions):
            revision = self._exact(revisions, family, contract_digest, version)
            self._own('record_failure', revision)
            self._authenticate('failure', failed, family, contract_digest, revision['body_digest'])
            if all(item['id'] != failed['id'] for item in revision['failures']):
                revision['failures'] = (revision['failures'] + [failed])[-_MAX_FAILURES:]
            return revision

        return json.loads(canonical_json(self._locked(change)))

    @staticmethod
    def _exact(revisions, family: str, contract_digest: str, version: int) -> dict[str, Any]:
        for revision in revisions:
            if (revision['family'], revision['contract_digest'], revision['version']) == (family, contract_digest, version):
                return revision
        raise ProcedureRejected('unknown_revision', 'No such procedure revision')

    def promote(self, family: str, contract_digest: str, version: int, *,
                protection: Iterable[Mapping[str, Any]] = ()) -> dict[str, Any]:
        """Make a candidate available to every origin, on evidence only.

        Only the origin that recorded the candidate promotes it, unless the
        host's ``authorize_foreign`` allows this exact promotion. Protection
        cases need no provenance: they can only block a promotion.

        Each protection case is a recording with ``expect`` (the report status
        the body must reach) and ``forbidden`` (capabilities it must not call).
        A revision whose contract needs more scopes than its parent is never
        promoted; it stays a separate candidate.
        """
        cases = [dict(case) for case in protection]

        def change(revisions):
            revision = self._exact(revisions, family, contract_digest, version)
            self._own('promote', revision)
            if revision['status'] != 'candidate':
                raise ProcedureRejected('not_candidate', 'Only a candidate revision can be promoted')
            contract = ProcedureContract.restore(revision['contract'])
            self._check_contract(contract, revision['body'])
            if not revision['evidence']:
                raise ProcedureRejected('unverified_evidence', 'Promotion requires verified evidence')
            for recording in revision['evidence']:
                replayed = self.replay(contract, revision['body'], recording)
                if replayed['status'] != 'achieved':
                    raise ProcedureRejected('regression', 'Recorded evidence no longer passes', {'evidence': recording['id'], **replayed})
            parent = revision['parent']
            if parent is not None:
                source = self._exact(revisions, family, parent['contract_digest'], parent['version'])
                if not set(contract.scopes) <= set(source['contract']['scopes']):
                    raise ProcedureRejected('widens_permissions', 'A revision that needs more scopes than its parent is not promoted')
            for case in cases:
                expected, forbidden = case.get('expect'), set(case.get('forbidden') or ())
                replayed = self.replay(contract, revision['body'], _recording(case))
                if replayed['status'] != expected or forbidden & set(replayed['capabilities']):
                    raise ProcedureRejected('protection_failed', 'A protection case did not hold', {'case': case.get('id'), **replayed})
            revision['status'], revision['promoted_at'] = 'promoted', self.now()
            return revision

        return json.loads(canonical_json(self._locked(change)))

    def retire(self, family: str, contract_digest: str, version: int, reason: str) -> dict[str, Any]:
        """Withdraw a revision from reuse. Its evidence and history remain."""
        if not isinstance(reason, str) or not reason.strip() or len(reason) > 300:
            raise ValueError('Retirement requires a bounded reason')

        def change(revisions):
            revision = self._exact(revisions, family, contract_digest, version)
            self._own('retire', revision)
            revision['status'], revision['retired'] = 'retired', {'at': self.now(), 'reason': reason.strip()}
            return revision

        return json.loads(canonical_json(self._locked(change)))

    # ---- reuse ----------------------------------------------------------

    def find(self, family: str, *, scopes: Iterable[str]) -> list[dict[str, Any]]:
        """Revisions the current request may reuse, promoted first.

        Lookup is by the explicit goal family of the current request and never
        by similarity. A revision is offered only when its pinned capability
        revisions still match the registry and its scopes fit the granted
        ones. A candidate is offered only to the origin that recorded it.
        """
        granted, current = set(scopes), self.programs.capabilities.revisions()
        offered = []
        for revision in self._load():
            contract = revision['contract']
            if revision['family'] != family or revision['status'] == 'retired':
                continue
            if revision['status'] == 'candidate' and revision['origin'] != self.origin:
                continue
            if not set(contract['scopes']) <= granted:
                continue
            if any(current.get(name) != pinned for name, pinned in contract['capabilities'].items()):
                continue
            offered.append(revision)
        offered.sort(key=lambda item: (item['status'] != 'promoted', -item['version']))
        return json.loads(canonical_json(offered))

    def instantiate(self, revision: Mapping[str, Any], parameters: Mapping[str, Any]) -> dict[str, Any]:
        """The program for one revision and concrete parameters.

        The host admits it through ``TypedPrograms.envelope`` with the scopes
        and bindings of the current authorization, so reuse always runs under
        fresh permissions and reads the world again.
        """
        contract = ProcedureContract.restore(revision['contract'])
        parameters = self._parameters(contract, parameters)
        schema = dict(contract.parameters)
        if schema:
            from jsonschema import Draft202012Validator

            errors = sorted(error.message[:200] for error in Draft202012Validator(schema).iter_errors(dict(parameters)))
            if errors:
                raise ProcedureRejected('invalid_parameters', 'Parameters do not match the procedure contract', errors[:4])
        return self._program(contract, revision['body'])
