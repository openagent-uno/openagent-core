# Durable prerequisite source qualification

Date: 6 December 2026. Source candidate only; no published package or live
provider acceptance is claimed. Maintenance base: stable `v1.1.0`, `f4606dcb390a148f8a37f01b721135d34cd0921e`.

The optional public gateway previously forwarded `defer_unready` to the durable
runner, but a selected operation bypassed Runtime's ordinary-executor readiness
branch. Its delegation and first segment could be admitted while the configured
prerequisite was cold. The generic correction shares Runtime's bounded,
authorized prerequisite contract and checks a new operation before grant
capture. It retains ordinary admission, cancellation and continuation semantics.

The fixture in `tests/public/test_durable_admission.py` constructs the actual
`DurableOperationRunner`, `AgentExecutor`, `StatelessInference`, a staged
`CompletionStep`, the public HTTP gateway and a SQLite ledger. The host supplies
neutral identities, a readiness service and an explicit delegation adapter.
There are no external model calls.

Coverage includes repeated cold probes with no run/cursor/grant/inference;
simultaneous same-ID ready retries with one grant and canonical completion;
cancellation reserved during a ready probe; revoked authority; replay after
restart; automatic continuation without another prerequisite; missing readiness;
an independently admitted origin winning a concurrent cold probe; and unchanged
submissions, including cancellation-digest behavior, without the opt-in. Existing durable and ordinary
gateway/SDK regressions run alongside this fixture, including TypeScript wire
qualification with its locked compiler.

The cold regression also ran against the unmodified installed official beta168
wheel. It failed with HTTP 202 instead of the expected pre-admission HTTP 503.
The final main candidate passed 86 targeted tests. The final stable maintenance
candidate passed 122 targeted tests with zero skips, including 36 PostgreSQL
cases and the narrow operation-authority revocation regression. Source tests run
against the corrected main candidate and a separate maintenance
candidate based on stable `v1.1.0` (`f4606dcb390a148f8a37f01b721135d34cd0921e`).
The PostgreSQL suite uses a disposable PostgreSQL 17 instance and exercises the
same gateway/durable cases through the PostgreSQL adapter; it does not substitute
an in-memory store. This remains targeted source qualification, not the complete
installed-wheel/native release matrix.

The change does not alter `DurableOperationPolicy` or reinterpret an original
request deadline as the operation's lifetime. Admission waiting belongs to the
caller's finite queue policy; accepted operations retain the host's explicit
segment and lifetime limits. Provider readiness can change after the check.

Release remains a separate gate: reserve an unused version, build and qualify
the immutable Core/storage/gateway/SDK wheel cohort, then adopt its exact pins.
Neither existing beta168 assets nor any installed host package may be replaced
in place. A maintenance backport requires its own upstream source and wheel
qualification; copying this runtime into a consumer is not an adoption path.

## Maintenance release path, not activated

The stable release and matching five-wheel cohort exist as `v1.1.0`. The
newer `1.2.0b1` source includes an independent MongoDB backend and is not required
for this correction. A reviewed maintenance candidate can start at the stable
tag and carry only this generic fix, tests and documentation. On 6 December,
the remote had no `v1.1.1*` tag or `v1.1.1` release; this observation neither
reserves that version nor authorizes publication.

The owner's `.github/workflows/release-embedding.yml` supports stable semver
tags, verifies the clean source commit, matches the tag to the source version,
and checks identical versions for Core, SQLite, PostgreSQL, gateway and Python
SDK. Its platform-contract and installed-engine qualification gates must pass
before publication. It rejects replacement of an existing release.

Before any tag is created, recheck remote reservations/tags/releases, reserve a
new maintenance version under the repository's release process, and update the
root project version, runtime version constant, and the four dependent package
versions/exact Core pins together. Build from a clean upstream commit with
`python packaging/build.py --out <empty-wheelhouse>` and qualify that immutable
wheelhouse through the stable branch's workflow, including its PostgreSQL and
S3 fixtures and pinned public Tools test wheels. No version was changed or
reserved during this source preparation.

An embedding process must install the complete matching released cohort; old
gateway, PostgreSQL and Python SDK distributions pin beta168 Core exactly and
cannot be mixed with a new Core version in that process. Separate remote
clients retain the existing wire protocol, including the public admission
policy. Moving an existing host from beta168 to a stable maintenance cohort also
includes intervening stable fixes and requires its own storage/configuration
and consumer acceptance. No host upgrade, migration or provider execution is
implied by these source tests.
