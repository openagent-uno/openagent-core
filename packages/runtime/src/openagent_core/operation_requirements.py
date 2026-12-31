"""Canonical proof for an explicitly authorized evolution of completed requirements.

No selector, effect, storage access or admission occurs while validating a proof.
Storage adapters persist it atomically with its immutable recovery ticket.
"""
from __future__ import annotations
from dataclasses import dataclass
from hashlib import sha256
import re
from typing import Any, Mapping
from .contracts import canonical_json

REQUIREMENTS_EVENT = 'run.operation.requirements_resume_requested'
REQUIREMENT_IDENTITY_FIELDS = ('author', 'initiator', 'authority', 'session_id', 'agent_id',
                               'audience', 'scopes', 'parent_run_id')
_FIELDS = frozenset({'version', 'revision', 'source_output_digest', 'input_digest',
                     'next_step_key', 'next_step_digest', 'authority_digest'})
_KEY = re.compile(r'[A-Za-z0-9_.:-]{1,120}')
_HASH = re.compile(r'[a-f0-9]{64}')


def validate_requirements_proof(value: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(value, Mapping) or set(value) != _FIELDS or type(value.get('version')) is not int or value['version'] != 1:
        raise ValueError('Invalid completed-requirements proof')
    for field in ('revision', 'next_step_key'):
        if not isinstance(value[field], str) or _KEY.fullmatch(value[field]) is None:
            raise ValueError('Invalid completed-requirements key')
    for field in ('source_output_digest', 'input_digest', 'next_step_digest', 'authority_digest'):
        if not isinstance(value[field], str) or _HASH.fullmatch(value[field]) is None:
            raise ValueError('Invalid completed-requirements digest')
    return dict(value)


def requirements_fingerprint(origin_run_id: str, source_run_id: str, key: str,
                             proof: Mapping[str, Any]) -> str:
    if any(not isinstance(value, str) or not value or len(value) > 300 for value in (origin_run_id, source_run_id, key)):
        raise ValueError('Invalid completed-requirements identity')
    return sha256(canonical_json(['completed-requirements-v1', origin_run_id, source_run_id, key,
                                 validate_requirements_proof(proof)]).encode()).hexdigest()


@dataclass(frozen=True, slots=True)
class OperationResumeOptions:
    origin_run_id: str
    segment_run_id: str
    tenant_id: str
    session_id: str
    status: str
    eligible: bool
    intent: str | None = None
    requirements_revision: str | None = None
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class OperationSignal:
    """Outcome of one event delivery. Only `delivered` stored a new value.

    `duplicate` is the same value again and `conflict` a different one for an
    event already received. Neither replaces the first value.
    """

    run_id: str
    key: str
    status: str
