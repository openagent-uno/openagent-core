"""Proof that a lost placement is excluded before its computer moves.

A placement that stopped without sealing (a crashed, powered-off or
partitioned node) may still be running somewhere. Moving its computer is
safe only once the host proves that the previous writer can no longer
reach the computer's storage, its peers or anything it could act through.
This module is the public contract for that proof; OpenAgent never decides
by itself that a node is gone.

- The host declares a `FencingPolicy` per topology: which dimensions of
  exclusion it must prove (`storage`, `network`, `credentials`, `power`) and
  what happens to the data (`continuity`). A topology without reliable
  fencing has no policy (`requires=None`): its computers stay closed.
- OpenAgent issues a `FenceChallenge` bound to the computer, the transfer,
  the lost machine and generation, the storage epoch and a fresh nonce. The
  challenge is stored with the transfer, so a retry presents the same one.
- The host's `FencingProvider.fence(challenge)` acts through its own
  authorities and returns an `ExclusionProof`: one `FenceEvidence` per
  dimension, each naming the mechanism and the digest of the evidence it
  retained, observed after the challenge was issued.
- `verify_exclusion` refuses a proof that is not bound to that exact
  challenge, observed before it or after it expired, missing a required
  dimension, or resting on an observation that never proves exclusion: a
  volume or claim that is merely bound, a timeout, a missed heartbeat or an
  expired lease. Only then may the transfer record the exclusion as
  `fenced` and the computer open elsewhere.

`continuity` states where the computer resumes. `shared-volume`: the next
placement attaches the same volume, so confirmed writes survive.
`last-seal`: it resumes from the last sealed archive and the lost
placement's later writes are abandoned, which an operator must accept by
name (`accepted_loss_by`).
"""

from __future__ import annotations

import hashlib
import re
import secrets
import time
from dataclasses import asdict, dataclass
from typing import Protocol

from .capabilities import CapabilityUnavailable
from .contracts import canonical_json

FENCING_API_VERSION = 1
DIMENSIONS = frozenset({"storage", "network", "credentials", "power"})
CONTINUITY = frozenset({"shared-volume", "last-seal"})
# Observations that are true of a healthy partitioned writer too.
NOT_EXCLUSION = frozenset({"volume-bound", "claim-bound", "pvc-bound", "timeout", "heartbeat-missed", "lease-expired",
                           "connection-lost", "unreachable"})
_SHA256 = re.compile(r"[a-f0-9]{64}")
_MECHANISM = re.compile(r"[a-z0-9][a-z0-9_.:/-]{0,199}")


class FenceRefused(CapabilityUnavailable):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class FencingPolicy:
    """What a host must prove for one topology. `requires=None`: no reliable fencing."""

    requires: frozenset | None
    continuity: str = "last-seal"
    window_seconds: float = 300.0

    def __post_init__(self):
        if self.requires is not None:
            if not self.requires or not set(self.requires) <= DIMENSIONS:
                raise ValueError("A fencing policy names known exclusion dimensions")
            object.__setattr__(self, "requires", frozenset(self.requires))
        if self.continuity not in CONTINUITY:
            raise ValueError("Unknown continuity")
        if not 0 < self.window_seconds <= 3600:
            raise ValueError("A fencing window is between zero and one hour")

    @property
    def reliable(self) -> bool:
        return self.requires is not None


@dataclass(frozen=True)
class FenceChallenge:
    allocation: str
    transfer_id: str
    machine: str
    generation: int
    epoch: int
    nonce: str
    issued_at: float
    expires_at: float
    requires: tuple
    continuity: str
    api_version: int = FENCING_API_VERSION

    @classmethod
    def issue(cls, policy: FencingPolicy, *, allocation, transfer_id, machine, generation, epoch, now=None):
        if not policy.reliable:
            raise FenceRefused("no_reliable_fencing", "This topology has no reliable fencing: the computer stays closed")
        now = time.time() if now is None else now
        return cls(allocation, transfer_id, machine, int(generation), int(epoch), secrets.token_hex(32), now, now + policy.window_seconds,
                   tuple(sorted(policy.requires)), policy.continuity)

    def to_wire(self) -> dict:
        return asdict(self)

    @classmethod
    def from_wire(cls, value: dict):
        return cls(**{**value, "requires": tuple(value["requires"])})


@dataclass(frozen=True)
class FenceEvidence:
    dimension: str
    mechanism: str
    observed_at: float
    evidence_sha256: str


@dataclass(frozen=True)
class ExclusionProof:
    nonce: str
    allocation: str
    transfer_id: str
    machine: str
    generation: int
    epoch: int
    evidence: tuple
    continuity: str
    issuer: str
    accepted_loss_by: str | None = None
    api_version: int = FENCING_API_VERSION

    def to_wire(self) -> dict:
        value = asdict(self)
        value["evidence"] = [asdict(item) if isinstance(item, FenceEvidence) else dict(item) for item in self.evidence]
        return value

    @classmethod
    def from_wire(cls, value: dict):
        evidence = tuple(FenceEvidence(**item) for item in value.get("evidence", ()))
        return cls(**{**value, "evidence": evidence})

    def digest(self) -> str:
        return hashlib.sha256(canonical_json(self.to_wire()).encode()).hexdigest()


class FencingProvider(Protocol):
    """The host's side: exclude the lost writer through its own authorities."""

    async def fence(self, challenge: FenceChallenge) -> ExclusionProof:
        """Act (revoke, detach, block) and return evidence observed after the challenge.

        Idempotent for the same challenge. Raise when exclusion cannot be
        established; the computer then stays closed."""
        ...


def verify_exclusion(challenge: FenceChallenge, proof: ExclusionProof, *, now=None) -> str:
    """Return the proof's digest, or raise `FenceRefused` with a stable code."""
    now = time.time() if now is None else now
    if not isinstance(proof, ExclusionProof) or proof.api_version != FENCING_API_VERSION:
        raise FenceRefused("malformed", "Not an exclusion proof of this API version")
    if (proof.nonce, proof.allocation, proof.transfer_id, proof.machine, proof.generation, proof.epoch) != (
            challenge.nonce, challenge.allocation, challenge.transfer_id, challenge.machine, challenge.generation, challenge.epoch):
        raise FenceRefused("unbound", "The proof is not bound to this challenge")
    if now > challenge.expires_at:
        raise FenceRefused("expired", "The challenge expired; a new one is required")
    if proof.continuity != challenge.continuity:
        raise FenceRefused("continuity_mismatch", "The proof states another continuity")
    if proof.continuity == "last-seal" and not (isinstance(proof.accepted_loss_by, str) and proof.accepted_loss_by.strip()):
        raise FenceRefused("loss_unaccepted", "Resuming from the last seal abandons writes; an operator must accept it")
    if not isinstance(proof.issuer, str) or not proof.issuer:
        raise FenceRefused("malformed", "A proof names its issuer")
    proven = set()
    for item in proof.evidence:
        if not isinstance(item, FenceEvidence) or item.dimension not in DIMENSIONS or not _MECHANISM.fullmatch(item.mechanism or ""):
            raise FenceRefused("malformed", "Unknown exclusion evidence")
        if item.mechanism.rsplit("/", 1)[-1] in NOT_EXCLUSION:
            raise FenceRefused("not_exclusion", f"`{item.mechanism}` does not prove that the writer is excluded")
        if not _SHA256.fullmatch(item.evidence_sha256 or ""):
            raise FenceRefused("malformed", "Evidence requires the digest of what was retained")
        if not challenge.issued_at <= item.observed_at <= min(now, challenge.expires_at):
            raise FenceRefused("stale", "Evidence was observed outside the challenge window")
        proven.add(item.dimension)
    missing = set(challenge.requires) - proven
    if missing:
        raise FenceRefused("incomplete", "Missing exclusion of: " + ", ".join(sorted(missing)))
    return proof.digest()
