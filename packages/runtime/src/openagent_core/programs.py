"""Typed programs: validated data compiled onto staged operations.

A trusted host registers named capabilities, each bound to one exact catalog
tool and an explicit replay contract. A program is JSON data that references
those names only. ``TypedPrograms`` validates it and exposes one versioned
``StagedOperation`` whose pure selector interprets the program from its
checkpoints. Durable execution, authorization, deadlines and recovery remain
the existing staged and durable operation contracts; this module adds no
runner, scheduler or storage.

A model is consulted only at declared decision points, through the ordinary
``CompletionStep``, and never beyond the admitted decision budget. With a
budget of zero the interpreter follows declared alternatives and reports
every other impediment.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, field
from hashlib import sha256
import json
import math
import re
from typing import Any, Callable, Iterable, Mapping

from .contracts import canonical_json
from .operations import (STEP_COMPLETED, STEP_STARTED, CompleteOperation, CompletionStep,
                         OperationInvocation, StagedOperation, ToolStep, WaitStep)


PROGRAM_API_VERSION = 1
PROGRAM_INPUT_KEY = 'openagent.program'
FINAL_STATUSES = ('achieved', 'completed', 'unverified', 'partial', 'blocked', 'stopped')

_ID = re.compile(r'[A-Za-z0-9_-]{1,20}')
_NAME = re.compile(r'[A-Za-z0-9_.:-]{1,80}')
_ARGUMENT = re.compile(r'[A-Za-z_][A-Za-z0-9_]{0,63}')
_CODE = re.compile(r'[a-z0-9_.-]{1,64}')
_INDEX = re.compile(r'[0-9]{1,6}')
_MAX_PROGRAM_BYTES = 64 * 1024
_MAX_NODES = 128
_MAX_DEPTH = 4
_MAX_LOOP_DEPTH = 2
_MAX_REPEAT = 64
_MAX_ATTEMPTS = 4
_MAX_STEPS = 240
_MAX_DECISIONS = 32
_MAX_KEY = 120
_MAX_REVISION_STEPS = 16
_MAX_PROMPT_BYTES = 48 * 1024
_UNARY = frozenset({'exists', 'absent', 'truthy', 'falsy'})
_BINARY = frozenset({'eq', 'ne', 'gt', 'ge', 'lt', 'le', 'in', 'contains'})
_COMPLEX_RECEIPT_SCHEMA = frozenset({
    '$ref', '$dynamicRef', '$recursiveRef', 'allOf', 'anyOf', 'oneOf', 'not', 'if', 'then', 'else',
    'dependencies', 'dependentSchemas', 'patternProperties', 'unevaluatedProperties',
})
_NODE_FIELDS = {
    'call': {'id', 'do', 'capability', 'args', 'expect', 'on', 'retry'},
    'wait': {'id', 'do', 'capability', 'args', 'until', 'timeout_seconds', 'interval_seconds'},
    'branch': {'id', 'do', 'when', 'then', 'else'},
    'repeat': {'id', 'do', 'times', 'until', 'body'},
    'foreach': {'id', 'do', 'items', 'max_items', 'body'},
    'decide': {'id', 'do', 'question'},
    'finish': {'id', 'do', 'status', 'code'},
}
_MISSING = object()

DECISION_SCHEMA: Mapping[str, Any] = {
    'type': 'object',
    'additionalProperties': False,
    'required': ['action', 'reason'],
    'properties': {
        'action': {'enum': ['continue', 'replan', 'stop']},
        'reason': {'type': 'string', 'maxLength': 400},
        'steps': {'type': 'array', 'maxItems': _MAX_REVISION_STEPS, 'items': {'type': 'object'}},
    },
}

_DECISION_INSTRUCTIONS = (
    'You are consulted at one declared decision point of a typed program. Answer with one JSON object. '
    'Use action "continue" to proceed with the remaining program, "stop" to end it and report the '
    'impediment, or "replan" with "steps" to run a bounded revision before the program continues. '
    'Revision steps use the same typed program nodes and may reference only the listed capabilities. '
    'A revision never receives new permissions and cannot contain another decision.'
)


class ProgramError(ValueError):
    """A program, envelope or revision is outside the typed contract."""

    def __init__(self, code: str, message: str, path: str = ''):
        super().__init__(f'{message} ({path})' if path else message)
        self.code = code
        self.path = path


@dataclass(frozen=True, slots=True)
class ProgramSettlement:
    """Wait for a started finite write with an exact, separately authorized read."""

    capability: str
    argument: str
    receipt_path: str
    state_path: str
    success: tuple[str, ...]
    failure: tuple[str, ...] = ()
    timeout_seconds: float = 600
    interval_seconds: float = 2
    apply_when: tuple[str, str] | None = None

    def __post_init__(self):
        if not isinstance(self.capability, str) or not _NAME.fullmatch(self.capability):
            raise ValueError('A settlement requires a bounded read capability name')
        if not isinstance(self.argument, str) or not _ARGUMENT.fullmatch(self.argument):
            raise ValueError('A settlement requires a public handle argument')
        paths = [self.receipt_path, self.state_path]
        if self.apply_when is not None:
            if (not isinstance(self.apply_when, tuple) or len(self.apply_when) != 2
                    or not isinstance(self.apply_when[1], str) or not _NAME.fullmatch(self.apply_when[1])):
                raise ValueError('A settlement selector is a receipt path and an exact text value')
            paths.append(self.apply_when[0])
        if any(not isinstance(path, str) or len(path) > 160 or
               any(not _NAME.fullmatch(part) for part in path.split('.')) for path in paths):
            raise ValueError('Settlement paths have bounded nonempty segments')
        if (not self.success or any(not isinstance(states, tuple) or len(states) > 16 or
                any(not isinstance(state, str) or not _NAME.fullmatch(state) for state in states)
                for states in (self.success, self.failure))):
            raise ValueError('A settlement requires bounded terminal states and at least one success')
        states = self.success + self.failure
        if len(set(states)) != len(states):
            raise ValueError('Settlement terminal states must be distinct')
        for seconds, limit in ((self.timeout_seconds, 10800), (self.interval_seconds, 60)):
            if type(seconds) not in (int, float) or not 0.1 <= seconds <= limit:
                raise ValueError('Settlement timing is outside the receipt wait bounds')
        if self.timeout_seconds > 3600 and self.interval_seconds < 15:
            raise ValueError('Extended settlement waits require at least 15 seconds between reads')

    def contract(self) -> dict[str, Any]:
        contract = {
            'capability': self.capability, 'argument': self.argument,
            'receipt_path': self.receipt_path, 'state_path': self.state_path,
            'success': sorted(self.success), 'failure': sorted(self.failure),
            'timeout_seconds': float(self.timeout_seconds), 'interval_seconds': float(self.interval_seconds),
        }
        if self.apply_when is not None:
            contract['apply_when'] = list(self.apply_when)
        return contract


@dataclass(frozen=True, slots=True)
class ProgramCapability:
    """One public capability name bound to an exact tool and replay contract.

    ``idempotent`` attests that the tool honors the key supplied through
    ``idempotency_argument``: replaying the same key never applies a second
    effect. Without it an interrupted write keeps the staged-operation rule
    and is never retried. ``retryable_outcomes`` lists typed failure codes the
    tool attests as applied-nothing; only those may be retried by a program.
    ``bound_arguments`` are supplied by the host envelope, never by a program.
    ``settlement`` declares an implicit read checkpoint after a finite start.
    ``output_schema`` declares the normalized receipt shape for predicate checks.
    """

    name: str
    source_id: str
    tool_name: str
    input_schema: Mapping[str, Any] = field(default_factory=dict)
    effect: str = 'read'
    idempotent: bool = False
    scopes: tuple[str, ...] = ()
    revision: str = '1'
    description: str = ''
    idempotency_argument: str | None = None
    bound_arguments: tuple[str, ...] = ()
    outcomes: tuple[str, ...] = ()
    retryable_outcomes: tuple[str, ...] = ()
    timeout_seconds: float = 60
    settlement: ProgramSettlement | None = None
    output_schema: Mapping[str, Any] | None = None

    def __post_init__(self):
        if not isinstance(self.name, str) or not _NAME.fullmatch(self.name):
            raise ValueError('A capability requires a bounded public name')
        for value in (self.source_id, self.tool_name):
            if not isinstance(value, str) or not 0 < len(value) <= 256 or value != value.strip():
                raise ValueError('A capability requires an exact source and tool')
        if self.effect not in {'read', 'write'} or type(self.idempotent) is not bool:
            raise ValueError('A capability declares a read or write effect and its replay contract')
        if not isinstance(self.input_schema, Mapping):
            raise TypeError('A capability input schema must be a JSON object')
        if not isinstance(self.revision, str) or not _NAME.fullmatch(self.revision):
            raise ValueError('A capability requires a bounded contract revision')
        if not isinstance(self.description, str) or len(self.description) > 600:
            raise ValueError('A capability description must be bounded text')
        for group in (self.scopes, self.bound_arguments, self.outcomes, self.retryable_outcomes):
            if not isinstance(group, tuple) or any(not isinstance(value, str) for value in group):
                raise TypeError('Capability collections must be immutable tuples of text')
        if any(not _NAME.fullmatch(scope) for scope in self.scopes):
            raise ValueError('Capability scopes must be bounded names')
        reserved = self.bound_arguments + ((self.idempotency_argument,) if self.idempotency_argument is not None else ())
        if any(not isinstance(name, str) or not _ARGUMENT.fullmatch(name) for name in reserved) \
                or len(set(reserved)) != len(reserved):
            raise ValueError('Reserved capability arguments must be distinct identifiers')
        if any(not _CODE.fullmatch(code) for code in self.outcomes + self.retryable_outcomes):
            raise ValueError('Capability outcomes must be bounded lowercase codes')
        if not set(self.retryable_outcomes) <= set(self.outcomes):
            raise ValueError('Retryable outcomes must be declared outcomes')
        if self.idempotent and self.effect == 'write' and self.idempotency_argument is None:
            raise ValueError('An idempotent write requires its idempotency argument')
        if (isinstance(self.timeout_seconds, bool) or not isinstance(self.timeout_seconds, (int, float))
                or not math.isfinite(self.timeout_seconds) or not 0.1 <= self.timeout_seconds <= 3600):
            raise ValueError('A capability deadline must be bounded seconds')
        if self.settlement is not None and (self.effect != 'write' or not isinstance(self.settlement, ProgramSettlement)):
            raise ValueError('Only write capabilities may declare a settlement')
        if self.output_schema is not None:
            if not isinstance(self.output_schema, Mapping):
                raise TypeError('A capability output schema must be a JSON object')
            from jsonschema import Draft202012Validator

            schema = json.loads(canonical_json(dict(self.output_schema)))
            Draft202012Validator.check_schema(schema)
            object.__setattr__(self, 'output_schema', schema)

    @property
    def replayable(self) -> bool:
        return self.effect == 'read' or self.idempotent

    @property
    def reserved_arguments(self) -> tuple[str, ...]:
        extra = (self.idempotency_argument,) if self.idempotency_argument is not None else ()
        return self.bound_arguments + extra

    def contract(self) -> dict[str, Any]:
        """Everything that decides how a call is built, authorized and replayed.

        This is pinned into an envelope at admission. A restart dispatches
        nothing unless the registered capability still has this exact contract.
        """
        contract = {
            'name': self.name, 'source_id': self.source_id, 'tool_name': self.tool_name,
            'input_schema': json.loads(canonical_json(dict(self.input_schema))),
            'effect': self.effect, 'idempotent': self.idempotent, 'scopes': sorted(self.scopes),
            'revision': self.revision, 'outcomes': sorted(self.outcomes),
            'retryable_outcomes': sorted(self.retryable_outcomes),
            'idempotency_argument': self.idempotency_argument,
            'bound_arguments': sorted(self.bound_arguments),
            'timeout_seconds': float(self.timeout_seconds),
        }
        if self.settlement is not None:
            contract['settlement'] = self.settlement.contract()
        if self.output_schema is not None:
            contract['output_schema'] = json.loads(canonical_json(dict(self.output_schema)))
        return contract


class ProgramCapabilities:
    """The host's closed allowlist of capabilities a program may name."""

    def __init__(self, capabilities: Iterable[ProgramCapability]):
        items = tuple(capabilities)
        if not items or any(not isinstance(item, ProgramCapability) for item in items):
            raise TypeError('The registry requires program capability definitions')
        self._by_name = {item.name: item for item in items}
        self._by_tool = {(item.source_id, item.tool_name): item for item in items}
        if len(self._by_name) != len(items) or len(self._by_tool) != len(items):
            raise ValueError('Capability names and exact tools must be unique')
        for item in items:
            if item.settlement is None:
                continue
            reader = self.get(item.settlement.capability)
            if reader is None or reader.effect != 'read' or item.settlement.argument in reader.reserved_arguments:
                raise ValueError('A settlement must name a registered read and a public argument')

    def __iter__(self):
        return iter(self._by_name.values())

    def __len__(self) -> int:
        return len(self._by_name)

    def get(self, name: str) -> ProgramCapability | None:
        return self._by_name.get(name) if isinstance(name, str) else None

    def by_tool(self, source_id: str, tool_name: str) -> ProgramCapability | None:
        return self._by_tool.get((source_id, tool_name))

    def revisions(self) -> dict[str, str]:
        return {name: item.revision for name, item in sorted(self._by_name.items())}

    @property
    def digest(self) -> str:
        contracts = [item.contract() for _, item in sorted(self._by_name.items())]
        return sha256(canonical_json(contracts).encode()).hexdigest()

    def describe(self, scopes: Iterable[str] | None = None) -> list[dict[str, Any]]:
        """Bounded model-facing descriptions of the capabilities inside ``scopes``."""
        granted = None if scopes is None else set(scopes)
        result = []
        for name, item in sorted(self._by_name.items()):
            if granted is not None and not set(item.scopes) <= granted:
                continue
            if granted is not None and item.settlement and not set(self.get(item.settlement.capability).scopes) <= granted:
                continue
            description = {
                'capability': name, 'effect': item.effect, 'description': item.description,
                'args': json.loads(canonical_json(dict(item.input_schema))),
                'outcomes': sorted(item.outcomes), 'retryable_outcomes': sorted(item.retryable_outcomes),
            }
            if item.settlement is not None:
                description['settlement'] = item.settlement.contract()
            if item.output_schema is not None:
                description['output_schema'] = json.loads(canonical_json(dict(item.output_schema)))
            result.append(description)
        return result


@dataclass(frozen=True, slots=True)
class ProgramBudget:
    """Explicit limits admitted with a program: model decisions and executed stages."""

    decisions: int = 0
    steps: int = 64

    def __post_init__(self):
        if type(self.decisions) is not int or not 0 <= self.decisions <= _MAX_DECISIONS:
            raise ValueError('The decision budget must be between zero and 32')
        if type(self.steps) is not int or not 1 <= self.steps <= _MAX_STEPS:
            raise ValueError('The step budget must be between one and 240')

    def snapshot(self) -> dict[str, int]:
        return {'decisions': self.decisions, 'steps': self.steps}


def receipt_of(result: Any) -> dict[str, Any]:
    """Read the typed receipt from a checkpointed tool envelope.

    A structured tool result wins, then one JSON object in a text block, then
    the plain mapping returned by a native function.
    """
    if not isinstance(result, Mapping):
        return {'value': result}
    structured = result.get('structuredContent')
    if isinstance(structured, Mapping):
        return dict(structured)
    content = result.get('content')
    if isinstance(content, list):
        for block in content:
            if isinstance(block, Mapping) and block.get('type') == 'text' and isinstance(block.get('text'), str):
                try:
                    value = json.loads(block['text'])
                except ValueError:
                    continue
                if isinstance(value, dict):
                    return value
    return dict(result)


def _lookup(value: Any, path: str) -> Any:
    if path == '':
        return value
    for part in path.split('.'):
        if isinstance(value, Mapping) and part in value:
            value = value[part]
        elif isinstance(value, list) and _INDEX.fullmatch(part) and int(part) < len(value):
            value = value[int(part)]
        else:
            return _MISSING
    return value


def _number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _reference(value: Any) -> tuple[str, str] | None:
    """Return (kind, target) for an exact ``{"$ref": ...}`` or ``{"$input": ...}`` object."""
    if isinstance(value, Mapping) and len(value) == 1:
        (kind, target), = value.items()
        if kind in {'$ref', '$input'}:
            return kind, target
    return None


def _has_reference(value: Any) -> bool:
    if _reference(value) is not None:
        return True
    if isinstance(value, Mapping):
        return any(_has_reference(item) for item in value.values())
    if isinstance(value, list):
        return any(_has_reference(item) for item in value)
    return False


class _Unresolved(Exception):
    def __init__(self, reference: str):
        super().__init__(reference)
        self.reference = reference


class _Scope:
    """Receipts visible to references, innermost repetition first."""

    def __init__(self, parent: _Scope | None = None):
        self.values: dict[str, Any] = {}
        self.parent = parent

    def get(self, node_id: str) -> Any:
        scope: _Scope | None = self
        while scope is not None:
            if node_id in scope.values:
                return scope.values[node_id]
            scope = scope.parent
        return _MISSING

    def set(self, node_id: str, value: Any) -> None:
        self.values[node_id] = value

    def flatten(self) -> dict[str, Any]:
        chain, scope = [], self
        while scope is not None:
            chain.append(scope.values)
            scope = scope.parent
        merged: dict[str, Any] = {}
        for values in reversed(chain):
            merged.update(values)
        return merged


def _read(kind: str, target: str, visible: Mapping[str, Any], parameters: Mapping[str, Any]) -> Any:
    head, _, rest = target.partition('.')
    if kind == '$input':
        return _lookup(parameters.get(head, _MISSING), rest) if head in parameters else _MISSING
    value = visible.get(head, _MISSING)
    return _MISSING if value is _MISSING else _lookup(value, rest)


def _resolve(value: Any, visible: Mapping[str, Any], parameters: Mapping[str, Any]) -> Any:
    reference = _reference(value)
    if reference is not None:
        found = _read(reference[0], reference[1], visible, parameters)
        if found is _MISSING:
            raise _Unresolved(reference[1])
        return json.loads(canonical_json(found))
    if isinstance(value, Mapping):
        return {key: _resolve(item, visible, parameters) for key, item in value.items()}
    if isinstance(value, list):
        return [_resolve(item, visible, parameters) for item in value]
    return value


def _truth(predicate: Mapping[str, Any], subject: Any, visible: Mapping[str, Any],
           parameters: Mapping[str, Any]) -> bool | None:
    """Total three-valued evaluation: ``True``, ``False`` or ``None`` for unknown.

    Missing evidence is unknown, never false, so negating it stays unknown.
    Only ``exists`` and ``absent`` ask about presence itself and are always
    definite. Operands that cannot be compared are unknown as well.
    """
    if 'all' in predicate:
        values = [_truth(item, subject, visible, parameters) for item in predicate['all']]
        return False if False in values else (None if None in values else True)
    if 'any' in predicate:
        values = [_truth(item, subject, visible, parameters) for item in predicate['any']]
        return True if True in values else (None if None in values else False)
    if 'not' in predicate:
        value = _truth(predicate['not'], subject, visible, parameters)
        return None if value is None else not value
    if predicate.get('ref') is not None:
        left = _read('$ref', predicate['ref'], visible, parameters)
    else:
        left = _lookup(subject, predicate.get('path') or '')
    operation = predicate['op']
    if operation == 'exists':
        return left is not _MISSING
    if operation == 'absent':
        return left is _MISSING
    if left is _MISSING:
        return None
    if operation == 'truthy':
        return bool(left)
    if operation == 'falsy':
        return not left
    try:
        right = _resolve(predicate.get('value'), visible, parameters)
    except _Unresolved:
        return None
    if operation in {'eq', 'ne'}:
        same = type(left) is type(right) and left == right or (_number(left) and _number(right) and left == right)
        return same if operation == 'eq' else not same
    if operation == 'in':
        if not isinstance(right, list):
            return None
        return any(type(item) is type(left) and item == left for item in right)
    if operation == 'contains':
        if isinstance(left, list):
            return any(type(item) is type(right) and item == right for item in left)
        if isinstance(left, str) and isinstance(right, str):
            return right in left
        return None
    if not _number(left) or not _number(right):
        return None
    return {'gt': left > right, 'ge': left >= right, 'lt': left < right, 'le': left <= right}[operation]


def _holds(predicate: Mapping[str, Any], subject: Any, visible: Mapping[str, Any],
           parameters: Mapping[str, Any]) -> bool:
    """A predicate holds only when it is positively true; unknown does not hold."""
    return _truth(predicate, subject, visible, parameters) is True


def _brief(value: Any, limit: int = 1200) -> Any:
    """A bounded, deterministic projection of a receipt for prompts and reports."""
    encoded = canonical_json(value)
    if len(encoded.encode()) <= limit:
        return json.loads(encoded)
    if isinstance(value, Mapping):
        kept: dict[str, Any] = {}
        for key in sorted(value):
            item = value[key]
            if item is None or isinstance(item, (bool, int, float)):
                kept[key] = item
            elif isinstance(item, str):
                kept[key] = item[:160]
            if len(canonical_json(kept).encode()) > limit:
                kept.pop(key)
                break
        kept['truncated'] = True
        return kept
    return {'truncated': True}


class _Yield(Exception):
    def __init__(self, step: Any):
        super().__init__('pending stage')
        self.step = step


class _Validator:
    """Normalizes program data. Validating a normalized program is the identity."""

    def __init__(self, capabilities: ProgramCapabilities, scopes: Iterable[str], bindings: Mapping[str, Any],
                 *, parameters: Iterable[str] = (), reserved_ids: Iterable[str] = (),
                 known_ids: Iterable[str] = (), allow_decide: bool = True,
                 allowed: Iterable[str] | None = None,
                 validate_arguments: Callable[[ProgramCapability, Any], list[str]]):
        self.capabilities = capabilities
        self.scopes = set(scopes)
        self.bindings = bindings
        self.parameters = set(parameters)
        self.ids = set(reserved_ids)
        # Receipts a reference may read, innermost repetition last. A node is
        # shown only once its receipt can exist, so a reference always names
        # an earlier node whose receipt is in scope where it is read.
        self.frames: list[set[str]] = [set(known_ids)]
        self.collections: set[str] = set()
        self.active_collections: set[str] = set()
        self.allow_decide = allow_decide
        self.allowed = None if allowed is None else set(allowed)
        self.validate_arguments = validate_arguments
        self.named: set[str] = set()
        self.count = 0

    def show(self, node_id: str) -> None:
        self.frames[-1].add(node_id)

    def refer(self, kind: str, target: Any, path: str) -> None:
        """Accept only a reference this interpreter can resolve by construction."""
        if not isinstance(target, str) or not target or len(target) > 200:
            self.fail('invalid_reference', 'A reference names a node or parameter path', path)
        parts = target.split('.')
        if any(not part for part in parts):
            self.fail('invalid_reference', 'A reference path has no empty segments', path)
        if kind == '$input':
            if not _ARGUMENT.fullmatch(parts[0]) or parts[0] not in self.parameters:
                self.fail('invalid_reference', 'A reference names a parameter outside this admission', path)
        elif not _ID.fullmatch(parts[0]) or not any(parts[0] in frame for frame in self.frames):
            self.fail('invalid_reference', 'A reference names an earlier node whose receipt is in scope', path)
        elif len(parts) > 1 and parts[0] in self.collections:
            active = parts[0] in self.active_collections
            fields = {'item', 'index'} if active else {'iterations'}
            if parts[1] not in fields:
                self.fail('invalid_reference', 'The collection binding is outside its iteration scope', path)

    def fail(self, code: str, message: str, path: str):
        raise ProgramError(code, message, path)

    def steps(self, value: Any, path: str, depth: int, loops: int) -> list[dict[str, Any]]:
        if value is None:
            return []
        if not isinstance(value, list):
            self.fail('invalid_program', 'Steps must be a list of nodes', path)
        if depth > _MAX_DEPTH:
            self.fail('program_too_deep', 'The program nests too deeply', path)
        return [self.node(item, f'{path}[{index}]', depth, loops) for index, item in enumerate(value)]

    def node(self, value: Any, path: str, depth: int, loops: int) -> dict[str, Any]:
        kind = value.get('do') if isinstance(value, Mapping) else None
        if not isinstance(kind, str) or kind not in _NODE_FIELDS:
            self.fail('invalid_node', 'A node declares one known kind', path)
        if set(value) - _NODE_FIELDS[kind]:
            self.fail('invalid_node', 'A node contains undeclared fields', path)
        node_id = value.get('id')
        if not isinstance(node_id, str) or not _ID.fullmatch(node_id) or node_id == 'postcondition':
            self.fail('invalid_node', 'A node requires a bounded identifier', path)
        if node_id in self.ids:
            self.fail('duplicate_node', 'Node identifiers are unique within a program', path)
        self.ids.add(node_id)
        self.count += 1
        if self.count > _MAX_NODES:
            self.fail('program_too_large', 'The program has too many nodes', path)
        return getattr(self, '_' + kind)(value, node_id, path, depth, loops)

    def capability(self, name: Any, path: str, *, read_only: bool = False) -> ProgramCapability:
        capability = self.capabilities.get(name)
        if capability is None or (self.allowed is not None and capability.name not in self.allowed):
            self.fail('unknown_capability', 'The program names a capability outside the registry', path)
        self.named.add(capability.name)
        if not set(capability.scopes) <= self.scopes:
            self.fail('scope_denied', 'The capability needs a scope outside this admission', path)
        if read_only and capability.effect != 'read':
            self.fail('write_in_read_position', 'This position accepts only a read capability', path)
        if any(name not in self.bindings for name in capability.bound_arguments):
            self.fail('binding_missing', 'The host did not bind an argument this capability requires', path)
        return capability

    def arguments(self, capability: ProgramCapability, value: Any, path: str) -> dict[str, Any]:
        if value is None:
            value = {}
        if not isinstance(value, Mapping) or any(not isinstance(key, str) for key in value):
            self.fail('invalid_arguments', 'Arguments are a JSON object', path)
        if set(value) & set(capability.reserved_arguments):
            self.fail('reserved_argument', 'A program cannot supply a host-reserved argument', path)
        try:
            arguments = json.loads(canonical_json(dict(value)))
        except (TypeError, ValueError):
            self.fail('invalid_arguments', 'Arguments are a JSON object', path)
        self.collect(arguments, path)
        errors = self.validate_arguments(capability, arguments)
        if errors:
            self.fail('invalid_arguments', 'Arguments do not match the capability schema: ' + errors[0], path)
        return arguments

    def collect(self, value: Any, path: str) -> None:
        reference = _reference(value)
        if reference is not None:
            self.refer(reference[0], reference[1], path)
            return
        if isinstance(value, Mapping):
            for item in value.values():
                self.collect(item, path)
        elif isinstance(value, list):
            for item in value:
                self.collect(item, path)

    def receipt_path(self, schema: Any, target: str, path: str) -> None:
        """Reject a missing property only where the schema rules it out."""
        parts = target.split('.')
        for index, name in enumerate(parts):
            if not isinstance(schema, Mapping) or _COMPLEX_RECEIPT_SCHEMA.intersection(schema):
                return
            kind = schema.get('type')
            if kind not in (None, 'object') or (kind is None and _INDEX.fullmatch(name)):
                return
            properties = schema.get('properties', {})
            if name in properties:
                schema = properties[name]
                continue
            if schema.get('additionalProperties') is False:
                parent = '.'.join(parts[:index]) or '<receipt>'
                siblings = ', '.join(repr(name[:80]) for name in sorted(properties)[:12]) or 'none'
                self.fail('invalid_receipt_path', f'Receipt path {target!r} has no field {name!r} under {parent!r}. '
                          f'Declared fields there are {siblings}', path)
            return

    def predicate(self, value: Any, path: str, depth: int = 0, *,
                  output_schema: Mapping[str, Any] | None = None, subject_available: bool = True) -> dict[str, Any]:
        if not isinstance(value, Mapping) or depth > 6:
            self.fail('invalid_predicate', 'A predicate is bounded typed data', path)
        for combinator in ('all', 'any'):
            if combinator in value:
                items = value[combinator]
                if set(value) != {combinator} or not isinstance(items, list) or not 1 <= len(items) <= 16:
                    self.fail('invalid_predicate', 'A combinator holds one to sixteen predicates', path)
                return {combinator: [self.predicate(item, f'{path}.{combinator}', depth + 1,
                                                    output_schema=output_schema, subject_available=subject_available)
                                     for item in items]}
        if 'not' in value:
            if set(value) != {'not'}:
                self.fail('invalid_predicate', 'A negation holds one predicate', path)
            return {'not': self.predicate(value['not'], path + '.not', depth + 1,
                                          output_schema=output_schema, subject_available=subject_available)}
        operation = value.get('op')
        if set(value) - {'path', 'ref', 'op', 'value'} or operation not in _UNARY | _BINARY:
            self.fail('invalid_predicate', 'A predicate compares one operand with a known operator', path)
        target, reference = value.get('path'), value.get('ref')
        if reference is not None and target is not None:
            self.fail('invalid_predicate', 'A predicate reads either its subject or a reference', path)
        for text in (target, reference):
            if text is not None and (not isinstance(text, str) or len(text) > 200):
                self.fail('invalid_predicate', 'Predicate paths are bounded text', path)
        result: dict[str, Any] = {'op': operation}
        if reference is not None:
            if not reference:
                self.fail('invalid_predicate', 'A predicate reference names a node', path)
            self.refer('$ref', reference, path)
            result['ref'] = reference
        else:
            if target and any(not part for part in target.split('.')):
                self.fail('invalid_predicate', 'A predicate path has no empty segments', path)
            if target and not subject_available:
                self.fail('invalid_guard_path', 'This control predicate has no subject receipt. '
                          'Use "ref" with an earlier node and its receipt path', path)
            if target and output_schema is not None:
                self.receipt_path(output_schema, target, path)
            result['path'] = target or ''
        if operation in _BINARY:
            if 'value' not in value:
                self.fail('invalid_predicate', 'A comparison requires its value', path)
            try:
                result['value'] = json.loads(canonical_json(value['value']))
            except (TypeError, ValueError):
                self.fail('invalid_predicate', 'A comparison value is JSON data', path)
            self.collect(result['value'], path)
        elif value.get('value') is not None:
            self.fail('invalid_predicate', 'This operator takes no value', path)
        return result

    def optional_predicate(self, value: Any, path: str, *,
                           output_schema: Mapping[str, Any] | None = None,
                           subject_available: bool = True) -> dict[str, Any] | None:
        return None if value is None else self.predicate(value, path, output_schema=output_schema,
                                                         subject_available=subject_available)

    def seconds(self, value: Any, default: float, low: float, high: float, path: str) -> float | int:
        if value is None:
            return default
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) \
                or not low <= value <= high:
            self.fail('invalid_deadline', 'Deadlines and intervals are bounded seconds', path)
        return value

    def _call(self, value, node_id, path, depth, loops):
        capability = self.capability(value.get('capability'), path)
        handlers = value.get('on') or {}
        if not isinstance(handlers, Mapping) or len(handlers) > 12 or any(
                not isinstance(code, str) or not _CODE.fullmatch(code) for code in handlers):
            self.fail('invalid_node', 'Failure branches are keyed by typed codes', path)
        arguments = self.arguments(capability, value.get('args'), path + '.args')
        expect = self.optional_predicate(value.get('expect'), path + '.expect', output_schema=capability.output_schema)
        retry = value.get('retry')
        if retry is not None:
            if not isinstance(retry, Mapping) or set(retry) - {'on', 'attempts', 'wait'}:
                self.fail('invalid_retry', 'A retry declares codes, attempts and an optional wait', path)
            codes, attempts = retry.get('on'), retry.get('attempts', 2)
            if (not isinstance(codes, list) or not codes or any(not isinstance(code, str) for code in codes)
                    or len(set(codes)) != len(codes)
                    or any(code not in capability.retryable_outcomes for code in codes)):
                self.fail('invalid_retry', 'Only outcomes the capability attests as applied-nothing can be retried', path)
            if type(attempts) is not int or not 2 <= attempts <= _MAX_ATTEMPTS:
                self.fail('invalid_retry', 'A retry allows two to four attempts', path)
            hold = retry.get('wait')
            if hold is not None:
                if not isinstance(hold, Mapping) or set(hold) - {'capability', 'args', 'until', 'timeout_seconds', 'interval_seconds'}:
                    self.fail('invalid_retry', 'A retry wait is one read capability and its predicate', path)
                hold = self.wait_fields(hold, path + '.retry.wait')
            retry = {'on': sorted(codes), 'attempts': attempts, 'wait': hold}
        # The receipt exists once the call has an outcome: failure branches may read it.
        self.show(node_id)
        if (settlement := capability.settlement) is not None:
            reader = self.capability(settlement.capability, path + '.settlement', read_only=True)
            self.arguments(reader, {settlement.argument: {'$ref': f'{node_id}.{settlement.receipt_path}'}},
                           path + '.settlement.args')
        branches = {}
        for code in sorted(handlers):
            branches[code] = self.steps(handlers[code], f'{path}.on.{code}', depth + 1, loops)
        return {'id': node_id, 'do': 'call', 'capability': capability.name, 'args': arguments,
                'expect': expect, 'on': branches, 'retry': retry}

    def wait_fields(self, value, path):
        capability = self.capability(value.get('capability'), path, read_only=True)
        timeout = self.seconds(value.get('timeout_seconds'), 600, 0.1, 10800, path)
        interval = self.seconds(value.get('interval_seconds'), 2 if timeout <= 3600 else 15, 0.1, 60, path)
        if timeout > 3600 and interval < 15:
            self.fail('invalid_deadline', 'Extended waits read at most every 15 seconds', path)
        if value.get('until') is None:
            self.fail('invalid_node', 'A wait requires its terminal predicate', path)
        return {'capability': capability.name, 'args': self.arguments(capability, value.get('args'), path + '.args'),
                'until': self.predicate(value['until'], path + '.until', output_schema=capability.output_schema),
                'timeout_seconds': timeout, 'interval_seconds': interval}

    def _wait(self, value, node_id, path, depth, loops):
        fields = self.wait_fields(value, path)
        self.show(node_id)
        return {'id': node_id, 'do': 'wait', **fields}

    def _branch(self, value, node_id, path, depth, loops):
        if value.get('when') is None:
            self.fail('invalid_node', 'A branch requires its condition', path)
        when = self.predicate(value['when'], path + '.when', subject_available=False)
        self.show(node_id)
        return {'id': node_id, 'do': 'branch', 'when': when,
                'then': self.steps(value.get('then'), path + '.then', depth + 1, loops),
                'else': self.steps(value.get('else'), path + '.else', depth + 1, loops)}

    def _repeat(self, value, node_id, path, depth, loops):
        times = value.get('times')
        if type(times) is not int or not 1 <= times <= _MAX_REPEAT:
            self.fail('invalid_node', 'A repetition is bounded to 64 iterations', path)
        if loops >= _MAX_LOOP_DEPTH:
            self.fail('program_too_deep', 'Repetitions nest at most twice', path)
        # The iteration count is readable from the second iteration on and
        # afterwards; receipts of the body stay inside the repetition.
        self.show(node_id)
        self.frames.append(set())
        try:
            body = self.steps(value.get('body'), path + '.body', depth + 1, loops + 1)
            if not body:
                self.fail('invalid_node', 'A repetition requires a body', path)
            until = self.optional_predicate(value.get('until'), path + '.until', subject_available=False)
        finally:
            self.frames.pop()
        return {'id': node_id, 'do': 'repeat', 'times': times, 'until': until, 'body': body}

    def _foreach(self, value, node_id, path, depth, loops):
        limit = value.get('max_items')
        if type(limit) is not int or not 1 <= limit <= _MAX_REPEAT:
            self.fail('invalid_node', 'A collection is bounded to 64 items', path)
        if loops >= _MAX_LOOP_DEPTH:
            self.fail('program_too_deep', 'Repetitions nest at most twice', path)
        reference = _reference(value.get('items'))
        if reference is None:
            self.fail('invalid_reference', 'Collection items require one exact reference', path + '.items')
        self.refer(*reference, path + '.items')
        self.collections.add(node_id)
        self.active_collections.add(node_id)
        self.frames.append({node_id})
        try:
            body = self.steps(value.get('body'), path + '.body', depth + 1, loops + 1)
            if not body:
                self.fail('invalid_node', 'A collection requires a body', path)
        finally:
            self.frames.pop()
            self.active_collections.remove(node_id)
        self.show(node_id)
        return {'id': node_id, 'do': 'foreach', 'items': dict(value['items']), 'max_items': limit, 'body': body}

    def _decide(self, value, node_id, path, depth, loops):
        question = value.get('question')
        if not self.allow_decide:
            self.fail('decision_not_allowed', 'A revision cannot contain another decision', path)
        if not isinstance(question, str) or not question.strip() or len(question) > 600:
            self.fail('invalid_node', 'A decision requires a bounded question', path)
        self.show(node_id)
        return {'id': node_id, 'do': 'decide', 'question': question.strip()}

    def _finish(self, value, node_id, path, depth, loops):
        status, code = value.get('status'), value.get('code')
        if status not in {'done', 'partial', 'blocked', 'stopped'}:
            self.fail('invalid_node', 'A finish declares done, partial, blocked or stopped', path)
        if code is not None and (not isinstance(code, str) or not _CODE.fullmatch(code)):
            self.fail('invalid_node', 'A finish code is a bounded lowercase code', path)
        return {'id': node_id, 'do': 'finish', 'status': status, 'code': code}


_RESTART_CODES = frozenset({'migration_required', 'capability_contract_changed'})


def _contract_text(contract: Any) -> str | None:
    """Canonical text of a pinned contract; storage may widen a whole-second deadline."""
    try:
        plain = json.loads(canonical_json(dict(contract)))
    except (TypeError, ValueError):
        return None
    if _number(plain.get('timeout_seconds')):
        plain['timeout_seconds'] = float(plain['timeout_seconds'])
    return canonical_json(plain)


def _node_ids(steps: Iterable[Mapping[str, Any]], *, receipts: bool = False) -> set[str]:
    found: set[str] = set()
    for node in steps:
        if not receipts or node['do'] != 'finish':
            found.add(node['id'])
        for name in ('then', 'else', 'body'):
            found |= _node_ids(node.get(name) or (), receipts=receipts)
        for branch in (node.get('on') or {}).values():
            found |= _node_ids(branch, receipts=receipts)
    return found


class TypedPrograms:
    """Validate typed programs and interpret them as one staged operation.

    Register ``operation`` and ``select`` with ``AgentExecutor`` and, for
    unattended continuation, with ``DurableOperationRunner``. ``admit`` is the
    pure host predicate ``(request, context, envelope) -> bool`` that decides,
    from the trusted execution context, whether this authority may run the
    envelope with the scopes and bindings it declares. Run input is caller
    data: an envelope found there grants nothing by itself, so ``select``
    refuses every envelope when no ``admit`` is configured.

    ``envelope`` and ``request_input`` are the trusted admission point. They
    pin the registered contract of every capability the program can reach.
    Each later stage, including one after a restart, compares those pins with
    the registry and ends blocked before dispatch when they differ. An
    envelope without pins, or of another API version, ends blocked as
    ``program_migration_required`` until trusted host code admits it again.
    """

    def __init__(self, capabilities: ProgramCapabilities, *, name: str = 'typed-program', version: int = 1,
                 max_budget: ProgramBudget | None = None, decision_preamble: str = '',
                 decision_timeout_seconds: float = 120,
                 admit: Callable[[Any, Any, Mapping[str, Any]], bool] | None = None):
        if not isinstance(capabilities, ProgramCapabilities):
            raise TypeError('Typed programs require a capability registry')
        if not isinstance(decision_preamble, str) or len(decision_preamble.encode()) > 8 * 1024:
            raise ValueError('The decision preamble must be bounded text')
        self.capabilities = capabilities
        self.name = name
        self.max_budget = max_budget or ProgramBudget()
        if not isinstance(self.max_budget, ProgramBudget):
            raise TypeError('The maximum budget must be a program budget')
        self.decision_preamble = decision_preamble
        self.decision_timeout_seconds = decision_timeout_seconds
        self.admit = admit
        self._validators: dict[str, Any] = {}
        self._admitted: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self.operation = StagedOperation(name, version, self._next_step)

    # ---- validation -----------------------------------------------------

    def argument_errors(self, capability: ProgramCapability, arguments: Any) -> list[str]:
        """Deterministic schema violations for program-visible arguments."""
        return self._argument_errors(capability, arguments)

    def _argument_errors(self, capability: ProgramCapability, arguments: Any, *, template: bool = False) -> list[str]:
        schema = dict(capability.input_schema)
        if not schema:
            return []
        validator = self._validators.get(capability.name)
        if validator is None:
            from jsonschema import Draft202012Validator

            Draft202012Validator.check_schema(schema)
            validator = self._validators[capability.name] = Draft202012Validator(schema)
        errors = validator.iter_errors(arguments)
        if template and _has_reference(arguments):
            # An unresolved value can change its type or the applicable
            # conditional schema, but not an enclosing literal object's keys.
            errors = (error for error in errors if error.validator in {'required', 'additionalProperties'}
                      and _reference(error.instance) is None
                      and not {'then', 'else'}.intersection(error.absolute_schema_path))
        return sorted(error.message[:200] for error in errors)[:4]

    def _validator(self, scopes, bindings, **options) -> _Validator:
        return _Validator(self.capabilities, scopes, bindings, validate_arguments=(
            lambda capability, arguments: self._argument_errors(capability, arguments, template=True)), **options)

    def envelope(self, program: Mapping[str, Any], *, parameters: Mapping[str, Any] | None = None,
                 scopes: Iterable[str] = (), budget: ProgramBudget | Mapping[str, Any] | None = None,
                 bindings: Mapping[str, Any] | None = None, effect_scope: str | None = None) -> dict[str, Any]:
        """Return the canonical operation input for a validated program.

        ``scopes`` are the permissions the host verified for this admission;
        every capability the program names must fit inside them. ``bindings``
        are host-attested constant arguments. ``effect_scope`` optionally
        names a stable domain identity for idempotency keys, so a program
        admitted again for the same durable objective reuses the keys of the
        effects it already applied.
        """
        return self._envelope({'api': PROGRAM_API_VERSION, 'program': program, 'parameters': parameters or {},
                               'scopes': list(scopes), 'budget': budget, 'bindings': bindings or {},
                               'effect_scope': effect_scope})

    def _verify_pins(self, pinned: Mapping[str, Any]) -> None:
        """Every pinned contract must still be the registered one, exactly."""
        for name in sorted(pinned):
            capability = self.capabilities.get(name)
            if capability is None or _contract_text(pinned[name]) != canonical_json(capability.contract()):
                raise ProgramError('capability_contract_changed',
                                   'A capability no longer has the contract pinned at admission', name)

    def _pins(self, named: Iterable[str], scopes, bindings, budget: ProgramBudget) -> dict[str, Any]:
        """Contracts of everything the program names or a budgeted revision may name."""
        names = set(named)
        if budget.decisions:
            granted = set(scopes)
            eligible = {item.name for item in self.capabilities
                        if set(item.scopes) <= granted and all(name in bindings for name in item.bound_arguments)}
            names |= {item.name for item in self.capabilities if item.name in eligible and
                      (item.settlement is None or item.settlement.capability in eligible)}
        return {name: self.capabilities.get(name).contract() for name in sorted(names)}

    def _envelope(self, value: Any, *, trusted: bool = True) -> dict[str, Any]:
        """Normalize an envelope. Only a ``trusted`` caller may pin contracts.

        Checkpointed inputs are not trusted to choose their own contracts:
        they must carry the pins of their admission and those must still match.
        """
        if not isinstance(value, Mapping):
            raise ProgramError('invalid_envelope', 'The program envelope is not this API version')
        api = value.get('api')
        if type(api) is not int or api != PROGRAM_API_VERSION:
            if type(api) is int and api >= 1:
                raise ProgramError('migration_required', 'The program envelope is another API version')
            raise ProgramError('invalid_envelope', 'The program envelope is not this API version')
        if set(value) - {'api', 'program', 'parameters', 'scopes', 'budget', 'bindings', 'effect_scope', 'contracts'}:
            raise ProgramError('invalid_envelope', 'The program envelope is not this API version')
        pinned = value.get('contracts')
        if pinned is None:
            if not trusted:
                raise ProgramError('migration_required', 'The program envelope carries no pinned contracts')
        elif not isinstance(pinned, Mapping) or len(pinned) > 256 or any(
                not isinstance(name, str) or not isinstance(item, Mapping) for name, item in pinned.items()):
            raise ProgramError('invalid_envelope', 'Pinned contracts are keyed by capability name')
        else:
            self._verify_pins(pinned)
        scopes = value.get('scopes') or []
        if not isinstance(scopes, (list, tuple)) or any(not isinstance(scope, str) or not _NAME.fullmatch(scope)
                                                         for scope in scopes) or len(scopes) > 64:
            raise ProgramError('invalid_envelope', 'Scopes are bounded names')
        budget = value.get('budget')
        try:
            budget = budget if isinstance(budget, ProgramBudget) else ProgramBudget(**dict(budget or {}))
        except (TypeError, ValueError):
            raise ProgramError('invalid_budget', 'The budget is outside its bounds') from None
        if budget.decisions > self.max_budget.decisions or budget.steps > self.max_budget.steps:
            raise ProgramError('invalid_budget', 'The budget exceeds what this host admits')
        bindings = value.get('bindings') or {}
        if not isinstance(bindings, Mapping) or len(bindings) > 16 or any(
                not isinstance(key, str) or not _ARGUMENT.fullmatch(key)
                or not (isinstance(item, str) and len(item) <= 300 or type(item) in (int, bool))
                for key, item in bindings.items()):
            raise ProgramError('invalid_envelope', 'Bindings are bounded scalar arguments')
        effect_scope = value.get('effect_scope')
        if effect_scope is not None and (not isinstance(effect_scope, str) or not 0 < len(effect_scope) <= 300):
            raise ProgramError('invalid_envelope', 'The effect scope is bounded text')
        parameters = value.get('parameters') or {}
        if not isinstance(parameters, Mapping) or any(not isinstance(key, str) or not _ARGUMENT.fullmatch(key)
                                                      for key in parameters):
            raise ProgramError('invalid_envelope', 'Parameters are a JSON object with identifier names')
        try:
            parameters = json.loads(canonical_json(dict(parameters)))
        except (TypeError, ValueError):
            raise ProgramError('invalid_envelope', 'Parameters are JSON data') from None
        program, named = self._program(value.get('program'), scopes, bindings, parameters,
                                       None if pinned is None else set(pinned))
        envelope = {'api': PROGRAM_API_VERSION, 'program': program, 'parameters': parameters,
                    'scopes': sorted(set(scopes)), 'budget': budget.snapshot(), 'bindings': dict(sorted(bindings.items())),
                    'effect_scope': effect_scope}
        if len(canonical_json(envelope).encode()) > _MAX_PROGRAM_BYTES:
            raise ProgramError('program_too_large', 'The program envelope exceeds its byte limit')
        # Pins are host data from the registry and sit outside the program byte limit.
        if pinned is None:
            envelope['contracts'] = self._pins(named, scopes, bindings, budget)
        else:
            envelope['contracts'] = {name: self.capabilities.get(name).contract() for name in sorted(pinned)}
        return envelope

    def _program(self, value: Any, scopes, bindings, parameters, pinned) -> tuple[dict[str, Any], set[str]]:
        if not isinstance(value, Mapping) or set(value) - {'objective', 'steps', 'postcondition', 'on_undeclared'}:
            raise ProgramError('invalid_program', 'A program declares its objective, steps and postcondition')
        objective = value.get('objective')
        if not isinstance(objective, str) or not objective.strip() or len(objective) > 400:
            raise ProgramError('invalid_program', 'A program requires a bounded objective')
        policy = value.get('on_undeclared') or 'stop'
        if policy not in {'stop', 'decide'}:
            raise ProgramError('invalid_program', 'Undeclared failures either stop or reach a decision')
        validator = self._validator(scopes, bindings, parameters=parameters, allowed=pinned)
        steps = validator.steps(value.get('steps'), 'steps', 1, 0)
        if not steps:
            raise ProgramError('invalid_program', 'A program requires at least one step')
        postcondition = value.get('postcondition')
        if postcondition is not None:
            if not isinstance(postcondition, Mapping) or set(postcondition) - {'capability', 'args', 'expect'} \
                    or postcondition.get('expect') is None:
                raise ProgramError('invalid_program', 'A postcondition is one read capability and its expectation')
            capability = validator.capability(postcondition.get('capability'), 'postcondition', read_only=True)
            postcondition = {'capability': capability.name,
                             'args': validator.arguments(capability, postcondition.get('args'), 'postcondition.args'),
                             'expect': validator.predicate(postcondition['expect'], 'postcondition.expect',
                                                           output_schema=capability.output_schema)}
        return ({'objective': objective.strip(), 'steps': steps, 'postcondition': postcondition,
                 'on_undeclared': policy}, validator.named)

    def revision(self, steps: Any, envelope: Mapping[str, Any]) -> list[dict[str, Any]]:
        """Validate revision steps against the admitted scopes and pins; never widens them."""
        if not isinstance(steps, list) or not 1 <= len(steps) <= _MAX_REVISION_STEPS:
            raise ProgramError('invalid_revision', 'A revision holds one to sixteen steps')
        admitted = envelope['program']['steps']
        validator = self._validator(envelope['scopes'], envelope['bindings'], parameters=envelope['parameters'],
                                    reserved_ids=_node_ids(admitted), known_ids=_node_ids(admitted, receipts=True),
                                    allow_decide=False, allowed=envelope['contracts'])
        return validator.steps(steps, 'revision', 2, 0)

    # ---- host composition -----------------------------------------------

    def request_input(self, envelope: Mapping[str, Any]) -> str:
        """Canonical run input selecting this program; only trusted host code creates it.

        This pins the registered contracts when the envelope carries none.
        The text is still caller-visible data: ``select`` admits it only
        through the host ``admit`` decision.
        """
        return canonical_json({PROGRAM_INPUT_KEY: self._envelope(envelope)})

    def select(self, request: Any, context: Any) -> OperationInvocation | None:
        """Pure host selector: a canonical program envelope or ordinary input.

        Run input never authorizes itself. A matching envelope is selected
        only when the host ``admit`` predicate returns exactly ``True`` for
        this request and trusted context; without one the selector fails
        closed. The selector pins nothing, so it selects the same inputs on
        every restart: an envelope that needs migration, or whose pins no
        longer match, is passed on unchanged and its operation ends blocked.
        """
        try:
            data = json.loads(request.input)
        except (TypeError, ValueError):
            return None
        if not isinstance(data, dict) or set(data) != {PROGRAM_INPUT_KEY}:
            return None
        if not callable(self.admit):
            raise PermissionError('Run input cannot admit a typed program; the host configured no admission')
        value = data[PROGRAM_INPUT_KEY]
        try:
            envelope = self._envelope(value, trusted=False)
        except ProgramError as error:
            if error.code not in _RESTART_CODES:
                raise
            envelope = value
        if self.admit(request, context, envelope) is not True:
            raise PermissionError('This authority may not run the selected program')
        return OperationInvocation(self.name, inputs=envelope)

    def _admit_inputs(self, inputs: Mapping[str, Any]) -> dict[str, Any]:
        plain = json.loads(canonical_json(dict(inputs)))
        digest = sha256(canonical_json(plain).encode()).hexdigest()
        envelope = self._admitted.get(digest)
        if envelope is None:
            envelope = self._envelope(plain, trusted=False)
            self._admitted[digest] = envelope
            if len(self._admitted) > 32:
                self._admitted.popitem(last=False)
        else:
            # The cache saves validation only; the registry is consulted before every stage.
            self._verify_pins(envelope['contracts'])
            self._admitted.move_to_end(digest)
        return envelope

    @staticmethod
    def _refusal(error: ProgramError) -> tuple[str, str]:
        """(code, reason) reported for inputs that may not be interpreted."""
        if error.code == 'migration_required':
            return 'program_migration_required', 'migration_required'
        if error.code == 'capability_contract_changed':
            return 'capability_contract_changed', error.path or error.code
        return 'program_invalid', error.code

    def _next_step(self, state: Any):
        try:
            envelope = self._admit_inputs(state.inputs)
        except ProgramError as error:
            code, reason = self._refusal(error)
            return CompleteOperation(canonical_json({
                'api': PROGRAM_API_VERSION, 'status': 'blocked', 'code': code, 'step': None,
                'reason': reason, 'objective': None, 'steps': len(state.results), 'decisions': 0,
                'failures': [], 'last': None,
            }))
        return _Interpreter(self, envelope, state.results, state.origin_run_id).next()

    # ---- read-only projections ------------------------------------------

    def status(self, inputs: Mapping[str, Any], events: Iterable[Any] = ()) -> dict[str, Any]:
        """Project checkpoint events into progress. Reads only; dispatches nothing."""
        results: dict[str, Any] = {}
        started: list[str] = []
        for event in events:
            payload = getattr(event, 'payload', None)
            if not isinstance(payload, Mapping) or not isinstance(payload.get('key'), str):
                continue
            if event.kind == STEP_STARTED:
                started.append(payload['key'])
            elif event.kind == STEP_COMPLETED:
                results[payload['key']] = payload.get('output')
        try:
            envelope = self._admit_inputs(inputs)
        except ProgramError as error:
            if error.code not in _RESTART_CODES:
                raise
            # An operator must see this: the run cannot continue as stored.
            code, reason = self._refusal(error)
            program = inputs.get('program') if isinstance(inputs, Mapping) else None
            objective = program.get('objective') if isinstance(program, Mapping) else None
            return {'objective': objective if isinstance(objective, str) else None, 'completed': len(results),
                    'state': 'migration_required' if error.code == 'migration_required' else 'blocked',
                    'code': code, 'reason': reason}
        interpreter = _Interpreter(self, envelope, results, 'status')
        step = interpreter.next()
        progress: dict[str, Any] = {
            'objective': envelope['program']['objective'], 'completed': len(results),
            'decisions': {'used': interpreter.decisions, 'budget': envelope['budget']['decisions']},
            'failures': interpreter.failures[-16:],
        }
        if isinstance(step, CompleteOperation):
            return {**progress, 'state': 'finished', 'report': json.loads(step.output)}
        if isinstance(step, CompletionStep):
            return {**progress, 'state': 'deciding', 'step': step.key}
        capability = self.capabilities.by_tool(step.source_id, step.tool_name)
        state = 'waiting' if isinstance(step, WaitStep) else ('observing' if capability.effect == 'read' else 'acting')
        return {**progress, 'state': state, 'step': step.key, 'capability': capability.name,
                'intent_recorded': step.key in started}

    def simulate(self, envelope: Mapping[str, Any],
                 oracle: Callable[[str, Mapping[str, Any], str], Any]) -> dict[str, Any]:
        """Interpret a program against recorded receipts, with no I/O and no model.

        ``oracle(capability, arguments, key)`` returns the recorded envelope or
        receipt for that exact call, or ``None`` when the recording holds none.
        """
        admitted = self._envelope(envelope)
        results: dict[str, Any] = {}
        for _ in range(_MAX_STEPS + 2):
            interpreter = _Interpreter(self, admitted, results, 'simulation')
            step = interpreter.next()
            if isinstance(step, CompleteOperation):
                return {'report': json.loads(step.output), 'trace': interpreter.trace}
            if isinstance(step, CompletionStep):
                return {'report': {'status': 'diverged', 'code': 'decision_required', 'step': step.key},
                        'trace': interpreter.trace}
            capability = self.capabilities.by_tool(step.source_id, step.tool_name)
            visible = {key: value for key, value in step.args.items() if key not in capability.reserved_arguments}
            answer = oracle(capability.name, visible, step.key)
            if answer is None:
                return {'report': {'status': 'diverged', 'code': 'unrecorded_step', 'step': step.key},
                        'trace': interpreter.trace}
            if isinstance(step, WaitStep) and not step.until(answer):
                return {'report': {'status': 'diverged', 'code': 'wait_unsatisfied', 'step': step.key},
                        'trace': interpreter.trace}
            results[step.key] = answer
        return {'report': {'status': 'diverged', 'code': 'step_limit', 'step': None}, 'trace': []}

    def trace(self, inputs: Mapping[str, Any], results: Mapping[str, Any]) -> dict[str, Any]:
        """The capability calls and report of a recorded run, for procedure evidence."""
        interpreter = _Interpreter(self, self._admit_inputs(inputs), dict(results), 'trace')
        step = interpreter.next()
        report = json.loads(step.output) if isinstance(step, CompleteOperation) else None
        return {'report': report, 'trace': interpreter.trace}


class _Interpreter:
    """One pure pass over a program: replay checkpoints, then name the next stage."""

    def __init__(self, programs: TypedPrograms, envelope: Mapping[str, Any], results: Mapping[str, Any],
                 origin_run_id: str):
        self.programs = programs
        self.capabilities = programs.capabilities
        self.envelope = envelope
        self.program = envelope['program']
        self.parameters = envelope['parameters']
        self.bindings = envelope['bindings']
        self.results = results
        self.budget = ProgramBudget(**envelope['budget'])
        self.origin = envelope['effect_scope'] or origin_run_id
        self.decisions = 0
        self.failures: list[dict[str, Any]] = []
        self.decided: dict[str, dict[str, Any]] = {}
        self.trace: list[dict[str, Any]] = []
        self.wrote = False
        self.last: dict[str, Any] | None = None

    def next(self):
        scope = _Scope()
        try:
            self._steps(self.program['steps'], '', scope)
            self._conclude(scope)
        except _Yield as pending:
            return pending.step
        raise AssertionError('A program always concludes')  # pragma: no cover

    # ---- outcomes -------------------------------------------------------

    def _finish(self, status: str, code: str | None = None, step: str | None = None, reason: str | None = None):
        report = {
            'api': PROGRAM_API_VERSION, 'status': status, 'code': code, 'step': step, 'reason': reason,
            'objective': self.program['objective'], 'steps': len(self.results), 'decisions': self.decisions,
            'failures': self.failures[-16:], 'last': self.last,
        }
        raise _Yield(CompleteOperation(canonical_json(report)))

    def _gate(self, key: str) -> None:
        if len(key) > _MAX_KEY:
            self._finish('blocked', 'key_overflow', None)
        if len(self.results) >= self.budget.steps:
            self._finish('blocked', 'step_budget_exhausted', key)

    def _record(self, key: str, capability: ProgramCapability, arguments: Any, receipt: Mapping[str, Any]) -> None:
        self.trace.append({'key': key, 'capability': capability.name, 'args': arguments, 'receipt': dict(receipt)})
        self.last = {'step': key, 'capability': capability.name, 'receipt': _brief(receipt)}

    def _idempotency_key(self, key: str) -> str:
        return 'program-' + sha256(canonical_json([self.origin, key]).encode()).hexdigest()

    def _arguments(self, capability: ProgramCapability, arguments: Mapping[str, Any], key: str) -> dict[str, Any]:
        final = dict(arguments)
        for name in capability.bound_arguments:
            final[name] = self.bindings[name]
        if capability.idempotency_argument is not None:
            final[capability.idempotency_argument] = self._idempotency_key(key)
        return final

    def _capability(self, name: str) -> ProgramCapability | None:
        """Only a capability pinned at admission can be dispatched."""
        return self.capabilities.get(name) if name in self.envelope['contracts'] else None

    @staticmethod
    def _failure(receipt: Mapping[str, Any]) -> str | None:
        if receipt.get('ok') is not False and not receipt.get('isError'):
            return None
        code = receipt.get('code')
        return code if isinstance(code, str) and _CODE.fullmatch(code) else 'failed'

    def _outcome(self, receipt: Mapping[str, Any], expect: Mapping[str, Any] | None, scope: _Scope) -> str | None:
        code = self._failure(receipt)
        if code is None and expect is not None:
            held = _truth(expect, receipt, scope.flatten(), self.parameters)
            if held is not True:
                return 'expectation_unmet' if held is False else 'expectation_unresolved'
        return code

    @staticmethod
    def _applied_nothing(capability: ProgramCapability, receipt: Mapping[str, Any], code: str) -> bool:
        """Whether this receipt permits another attempt.

        Every attempt of a write is a new call under a new key, so it runs
        only when the receipt itself is a typed failure that names this code
        and positively states ``effects: "none"``. A missing or different
        statement is an uncertain effect and is never retried.
        """
        if capability.effect == 'read':
            return receipt.get('effects', 'none') == 'none'
        return (receipt.get('ok') is False and not receipt.get('isError')
                and receipt.get('code') == code and receipt.get('effects') == 'none')

    def _guard(self, predicate: Mapping[str, Any], scope: _Scope, key: str) -> bool:
        """A control-flow guard is decided by evidence or the program ends blocked."""
        held = _truth(predicate, None, scope.flatten(), self.parameters)
        if held is None:
            self._finish('blocked', 'guard_unresolved', key)
        return held

    # ---- nodes ----------------------------------------------------------

    def _steps(self, nodes, prefix: str, scope: _Scope) -> None:
        for node in nodes:
            getattr(self, '_node_' + node['do'])(node, prefix, scope)

    def _invoke(self, capability: ProgramCapability, template: Mapping[str, Any], key: str, scope: _Scope):
        try:
            arguments = _resolve(template, scope.flatten(), self.parameters)
        except _Unresolved as missing:
            return {'ok': False, 'code': 'unresolved_reference', 'effects': 'none', 'reference': missing.reference}
        if key in self.results:
            receipt = receipt_of(self.results[key])
            self._record(key, capability, arguments, receipt)
            if capability.effect == 'write' and self._failure(receipt) is None:
                self.wrote = True
            return receipt
        errors = self.programs.argument_errors(capability, arguments)
        if errors:
            return {'ok': False, 'code': 'invalid_arguments', 'effects': 'none', 'errors': errors}
        self._gate(key)
        raise _Yield(ToolStep(key, capability.source_id, capability.tool_name,
                              self._arguments(capability, arguments, key),
                              idempotent=capability.replayable, timeout_seconds=capability.timeout_seconds))

    def _hold(self, wait: Mapping[str, Any], key: str, scope: _Scope) -> dict[str, Any]:
        capability = self._capability(wait['capability'])
        if capability is None:
            self._finish('blocked', 'capability_unavailable', key)
        try:
            arguments = _resolve(wait['args'], scope.flatten(), self.parameters)
        except _Unresolved:
            self._finish('blocked', 'unresolved_reference', key)
        predicate, visible, parameters, failure = wait['until'], scope.flatten(), self.parameters, self._failure

        def until(result: Any) -> bool:
            # A failed read is not evidence of readiness, whatever else it carries.
            receipt = receipt_of(result)
            return failure(receipt) is None and _holds(predicate, receipt, visible, parameters)

        if key in self.results:
            receipt = receipt_of(self.results[key])
            self._record(key, capability, arguments, receipt)
            if not until(self.results[key]):
                self._finish('blocked', 'wait_unsatisfied', key)
            return receipt
        if self.programs.argument_errors(capability, arguments):
            self._finish('blocked', 'invalid_arguments', key)
        self._gate(key)

        raise _Yield(WaitStep(key, capability.source_id, capability.tool_name,
                              self._arguments(capability, arguments, key), until=until,
                              timeout_seconds=wait['timeout_seconds'], interval_seconds=wait['interval_seconds']))

    def _node_call(self, node, prefix: str, scope: _Scope) -> None:
        key = prefix + node['id']
        capability = self._capability(node['capability'])
        if capability is None:
            self._finish('blocked', 'capability_unavailable', key)
        retry = node['retry']
        attempts = retry['attempts'] if retry else 1
        receipt: dict[str, Any] = {}
        code: str | None = None
        for attempt in range(1, attempts + 1):
            attempt_key = key if attempt == 1 else f'{key}.a{attempt}'
            receipt = self._invoke(capability, node['args'], attempt_key, scope)
            code = self._outcome(receipt, node['expect'], scope)
            if (code is None or not retry or attempt == attempts or code not in retry['on']
                    or not self._applied_nothing(capability, receipt, code)):
                break
            if retry['wait'] is not None:
                self._hold(retry['wait'], f'{key}.h{attempt}', scope)
        scope.set(node['id'], receipt)
        if capability.settlement is not None and receipt.get('status') == 'started' and self._failure(receipt) is None:
            code = self._settle(capability.settlement, receipt, node['id'], key, scope) or code
        if code is None:
            return
        self.failures.append({'step': key, 'code': code})
        branch = node['on'].get(code)
        if branch is not None:
            self._steps(branch, prefix, scope)
            return
        self._undeclared(node, key, code, receipt, scope)

    def _settle(self, settlement: ProgramSettlement, receipt: Mapping[str, Any], node_id: str,
                key: str, scope: _Scope) -> str | None:
        if receipt.get('ok') is not True:
            return 'settlement_start_unconfirmed'
        if settlement.apply_when is not None:
            path, expected = settlement.apply_when
            observed = _lookup(receipt, path)
            if not isinstance(observed, str) or not observed:
                return 'settlement_start_unconfirmed'
            if observed != expected:
                return None
        handle = _lookup(receipt, settlement.receipt_path)
        if type(handle) is not int and not (isinstance(handle, str) and handle.strip()):
            return 'settlement_handle_missing'
        wait = {
            'capability': settlement.capability,
            'args': {settlement.argument: {'$ref': f'{node_id}.{settlement.receipt_path}'}},
            'until': {'path': settlement.state_path, 'op': 'in', 'value': list(settlement.success + settlement.failure)},
            'timeout_seconds': settlement.timeout_seconds, 'interval_seconds': settlement.interval_seconds,
        }
        observed = self._hold(wait, f'{key}.settle', scope)
        return None if _lookup(observed, settlement.state_path) in settlement.success else 'settlement_failed'

    def _node_wait(self, node, prefix: str, scope: _Scope) -> None:
        scope.set(node['id'], self._hold(node, prefix + node['id'], scope))

    def _node_branch(self, node, prefix: str, scope: _Scope) -> None:
        chosen = 'then' if self._guard(node['when'], scope, prefix + node['id']) else 'else'
        scope.set(node['id'], {'taken': chosen})
        self._steps(node[chosen], prefix, scope)

    def _node_repeat(self, node, prefix: str, scope: _Scope) -> None:
        for iteration in range(1, node['times'] + 1):
            inner = _Scope(scope)
            self._steps(node['body'], f'{prefix}{node["id"]}:{iteration}.', inner)
            scope.set(node['id'], {'iterations': iteration})
            if node['until'] is not None and self._guard(node['until'], inner, f'{prefix}{node["id"]}:{iteration}'):
                break

    def _node_foreach(self, node, prefix: str, scope: _Scope) -> None:
        node_id = node['id']
        key = prefix + node_id
        # The input or prior receipt is already checkpointed when we enter
        # the loop. Replay derives the same element and ordinal every time.
        try:
            items = _resolve(node['items'], scope.flatten(), self.parameters)
        except _Unresolved:
            self._finish('blocked', 'unresolved_reference', key)
        if not isinstance(items, list):
            self._finish('blocked', 'collection_invalid', key)
        if len(items) > node['max_items']:
            self._finish('blocked', 'collection_limit_exceeded', key)
        for index, item in enumerate(items, 1):
            inner = _Scope(scope)
            inner.set(node_id, {'item': item, 'index': index})
            self._steps(node['body'], f'{key}:{index}.', inner)
        scope.set(node_id, {'iterations': len(items)})

    def _node_decide(self, node, prefix: str, scope: _Scope) -> None:
        key = prefix + node['id']
        decision = self._decision(key, {'question': node['question']}, 'decision_budget_exhausted')
        scope.set(node['id'], {'action': decision['action'], 'reason': decision['reason']})
        self._apply(decision, key, scope, None)

    def _node_finish(self, node, prefix: str, scope: _Scope) -> None:
        if node['status'] == 'done':
            self._conclude(scope)
        self._finish(node['status'], node['code'], prefix + node['id'])

    def _conclude(self, scope: _Scope) -> None:
        """The objective is achieved only when its postcondition is read back."""
        post = self.program['postcondition']
        if post is None:
            self._finish('unverified' if self.wrote else 'completed')
        capability = self._capability(post['capability'])
        if capability is None:
            self._finish('blocked', 'capability_unavailable', 'postcondition')
        receipt = self._invoke(capability, post['args'], 'postcondition', scope)
        code = self._outcome(receipt, post['expect'], scope)
        if code is None:
            self._finish('achieved')
        self._finish('partial', 'postcondition_unmet', 'postcondition', code)

    # ---- decisions ------------------------------------------------------

    def _undeclared(self, node, key: str, code: str, receipt: Mapping[str, Any], scope: _Scope) -> None:
        signature = f'{node["id"]}|{code}'
        decision = self.decided.get(signature)
        if decision is None:
            if self.program['on_undeclared'] != 'decide':
                self._finish('blocked', code, key)
            decision = self._decision(f'{key}.d', {
                'impediment': {'step': key, 'capability': node['capability'], 'code': code,
                               'receipt': _brief(receipt)},
            }, code)
            self.decided[signature] = decision
        self._apply(decision, f'{key}.d', scope, code)

    def _decision(self, key: str, situation: Mapping[str, Any], exhausted_code: str) -> dict[str, Any]:
        if key in self.results:
            self.decisions += 1
            return self._normalize(self.results[key])
        if self.decisions >= self.budget.decisions:
            self._finish('blocked', exhausted_code, key)
        self._gate(key)
        raise _Yield(CompletionStep(key, self._prompt(situation), DECISION_SCHEMA,
                                    timeout_seconds=self.programs.decision_timeout_seconds, max_attempts=2))

    def _normalize(self, raw: Any) -> dict[str, Any]:
        if not isinstance(raw, Mapping) or raw.get('action') not in {'continue', 'replan', 'stop'}:
            return {'action': 'stop', 'reason': 'invalid_decision', 'code': 'invalid_decision'}
        reason = raw.get('reason') if isinstance(raw.get('reason'), str) else ''
        if raw['action'] != 'replan':
            return {'action': raw['action'], 'reason': reason[:400]}
        try:
            return {'action': 'replan', 'reason': reason[:400],
                    'steps': self.programs.revision(raw.get('steps'), self.envelope)}
        except ProgramError as error:
            return {'action': 'stop', 'reason': error.code, 'code': 'invalid_revision'}

    def _apply(self, decision: Mapping[str, Any], key: str, scope: _Scope, blocked_code: str | None) -> None:
        if decision['action'] == 'replan':
            self._steps(decision['steps'], key + '.', scope)
        elif decision['action'] == 'stop':
            code = decision.get('code') or blocked_code
            self._finish('blocked' if code else 'stopped', code, key, decision.get('reason') or None)

    def _prompt(self, situation: Mapping[str, Any]) -> str:
        body = {
            'objective': self.program['objective'],
            'parameters': _brief(self.parameters, 2000),
            'situation': situation,
            'recent': [{'step': entry['key'], 'capability': entry['capability'],
                        'code': self._failure(entry['receipt'])} for entry in self.trace[-12:]],
            'remaining_decisions': self.budget.decisions - self.decisions - 1,
            'capabilities': [item for item in self.capabilities.describe(self.envelope['scopes'])
                             if item['capability'] in self.envelope['contracts']],
        }
        head = (self.programs.decision_preamble + '\n\n' if self.programs.decision_preamble else '') + _DECISION_INSTRUCTIONS
        text = head + '\n\n' + canonical_json(body)
        if len(text.encode()) > _MAX_PROMPT_BYTES:
            body['capabilities'] = [{'capability': item['capability'], 'effect': item['effect']}
                                    for item in body['capabilities']]
            text = head + '\n\n' + canonical_json(body)
        return text
