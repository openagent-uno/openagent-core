"""A provider-neutral qualification of moving a computer after its placement fails.

An adapter for a hypervisor, an orchestrator or a storage system runs
`qualify_failover` in its own laboratory, against its real backend, with a
`FailoverHarness` that knows how to write and read the computer's disk and
how to make a placement fail. The qualification drives only the broker's
public operations. It never decides that exclusion is proven: the adapter's
`exclude` does, and the qualification checks that nothing writes twice.

A run that cannot prove exclusion is a valid, fail-closed outcome. It is
reported as `withheld`, and the computer must then stay closed.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol

from .capabilities import CapabilityUnavailable


class FailoverHarness(Protocol):
    """What the adapter's laboratory provides to the qualification."""

    async def write(self, lease, text: str) -> None:
        """Write `text` to the computer's disk through the leased placement."""
        ...

    async def read(self, lease) -> str:
        """Read back what `write` stored, through the leased placement."""
        ...

    async def crash(self, lease) -> None:
        """Make the leased placement fail without a clean stop, as a power or process loss."""
        ...

    async def revive(self, lease) -> bool:
        """Let the failed placement come back by itself. Return whether it could write the disk."""
        ...

    async def recover(self, lease) -> None:
        """Do what the operator does to establish the failed placement's exclusion, or nothing."""
        ...


@dataclass
class FailoverReport:
    exclusion: str = "withheld"
    proof: str | None = None
    transfer_epoch: int | None = None
    activated_epoch: int | None = None
    restored_epoch: int | None = None
    steps: list = field(default_factory=list)

    def note(self, step):
        self.steps.append(step)


def _require(condition, message):
    if not condition:
        raise AssertionError(message)


async def qualify_failover(broker, harness, *, user, operator, task, transfer_id, restore_floor=None):
    """Fail a placement, move the computer and check that the old writer never returns.

    `user` may provision, attach and use the computer, and `operator` may
    transfer it. `restore_floor`, when given, also reopens the broker above
    that epoch, as after a restore of the authority database, and checks
    that the moved computer comes back above it.
    """
    report = FailoverReport()
    await broker.provision(user, task)
    first = await broker.attach(user, task)
    await harness.write(first, "before the failure")
    _require(await harness.read(first) == "before the failure", "The placement did not keep its write")
    report.note("written")

    await harness.crash(first)
    report.note("crashed")
    try:
        done = await broker.transfer(operator, task, transfer_id)
    except CapabilityUnavailable:
        status = await broker.transfer_status(operator, task, transfer_id)
        _require(status.state == "fencing" and status.exclusion is None, "An unproven move left the fence")
        try:
            await broker.attach(user, task)
        except CapabilityUnavailable:
            pass
        else:
            raise AssertionError("A computer whose move is unproven was attached")
        _require(not await harness.revive(first), "A failed placement wrote while its move was unproven")
        report.note("withheld")
        await harness.recover(first)
        try:
            done = await broker.transfer(operator, task, transfer_id)
        except CapabilityUnavailable:
            report.note("still withheld after recovery")
            return report
    report.exclusion, report.proof, report.transfer_epoch = "proven", done.exclusion.kind, done.epoch
    _require(done.state == "completed" and done.machine_id != first.machine_id, "The move did not complete")
    _require(await broker.transfer(operator, task, transfer_id) == done, "Repeating the move changed it")
    report.note("moved")

    _require(not await harness.revive(first), "The old placement wrote after the move")
    try:
        await broker.admit_target(user, first.host_id, first.generation)
    except (CapabilityUnavailable, PermissionError):
        pass
    else:
        raise AssertionError("The old generation was admitted after the move")
    moved = await broker.attach(user, task)
    _require(moved.machine_id == done.machine_id, "The computer attached to another placement")
    _require(moved.generation > first.generation and moved.epoch > done.epoch, "A fenced epoch was reused")
    _require(await harness.read(moved) == "before the failure", "The moved computer lost its disk")
    await harness.write(moved, "after the move")
    report.activated_epoch = moved.epoch
    report.note("reattached")

    if restore_floor is not None:
        await broker.reopen_after_restore(restore_floor)
        again = await broker.attach(user, task)
        _require(again.epoch > restore_floor, "An epoch below the restore floor was issued")
        _require(await harness.read(again) == "after the move", "The computer lost writes across reopening")
        _require(not await harness.revive(first), "The old placement wrote after reopening")
        report.restored_epoch = again.epoch
        report.note("reopened")
    return report
