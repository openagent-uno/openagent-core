import pytest
import pytest_asyncio
from openagent_capability_host import CapabilityHost, FileHistory, HostPaths
from openagent_tool_protocol import HostError

FilesystemServer = pytest.importorskip("openagent_filesystem.server").FilesystemServer


@pytest_asyncio.fixture
async def local(tmp_path):
    root = tmp_path / "work"
    root.mkdir()
    history = FileHistory(root, include=lambda name: name.suffix == ".txt", keep=3)
    host = CapabilityHost(
        paths=HostPaths(tmp_path / "state"),
        file_history=history,
        servers=(FilesystemServer(cwd=root, allowed_roots=[root]),),
    )
    await host.set_consent(True)
    try:
        yield root, host, history
    finally:
        await host.close()


async def write(host, value, path="example.txt", **kwargs):
    return await host.call(
        "filesystem",
        "write_file",
        {"path": path, "content": value},
        principal="owner",
        **kwargs,
    )


@pytest.mark.asyncio
async def test_restore_survives_reopen_and_preserves_other_files(local):
    root, host, history = local
    file = root / "example.txt"
    file.write_bytes(b"old\r\n")
    result = await write(host, "new", idempotency_key="op")
    key = result.meta["openagent/checkpoint"]
    replay = await write(host, "new", idempotency_key="op")
    assert replay.meta["openagent/checkpoint"] == key
    (root / "unrelated.txt").write_text("mine")
    await host.close()
    other = CapabilityHost(
        paths=host.paths,
        file_history=history,
        servers=(FilesystemServer(cwd=root, allowed_roots=[root]),),
    )
    try:
        assert (await history.preview(other, "owner", key))[1:] == (b"old\r\n", b"new")
        await history.restore(other, "owner", key)
        assert file.read_bytes() == b"old\r\n"
        assert (root / "unrelated.txt").read_text() == "mine"
        with pytest.raises(HostError):
            await history.restore(other, "owner", key)
    finally:
        await other.close()


@pytest.mark.asyncio
async def test_no_overwrites_or_cross_principal_restore(local):
    root, host, history = local
    result = await write(host, "first")
    key = result.meta["openagent/checkpoint"]
    with pytest.raises(HostError):
        await history.preview(host, "other", key)
    with pytest.raises(HostError):
        await history.restore(host, "other", key)
    (root / "example.txt").write_text("human")
    with pytest.raises(HostError):
        await history.restore(host, "owner", key)
    assert (root / "example.txt").read_text() == "human"


@pytest.mark.asyncio
async def test_undo_creation_dry_run_and_revocation(local):
    root, host, history = local
    key = (await write(host, "created")).meta["openagent/checkpoint"]
    dry = await host.call(
        "filesystem",
        "edit_file",
        {
            "path": "example.txt",
            "dryRun": True,
            "edits": [{"oldText": "created", "newText": "preview"}],
        },
        principal="owner",
    )
    assert "openagent/checkpoint" not in dry.meta
    await host.set_consent(False)
    with pytest.raises(HostError):
        await history.restore(host, "owner", key)
    assert (root / "example.txt").read_text() == "created"
    await host.set_consent(True)
    await history.restore(host, "owner", key)
    assert not (root / "example.txt").exists()


@pytest.mark.asyncio
async def test_symlink_hidden_and_retention(local):
    root, host, history = local
    file = root / "example.txt"
    key = (await write(host, "first")).meta["openagent/checkpoint"]
    for text in ("second", "third", "first"):
        await write(host, text)
    with pytest.raises(HostError):
        await history.restore(host, "owner", key)
    (root / "link.txt").symlink_to(file)
    for name in ("link.txt", ".hidden.txt", "unapproved.bin"):
        assert (await write(host, "changed", path=name)).is_error
    assert file.read_text() == "first"


@pytest.mark.asyncio
async def test_real_editor_and_patch(local):
    editor = pytest.importorskip("openagent_editor.server")
    root, host, history = local
    file = root / "example.txt"
    file.write_text("before\n")
    editor_host = CapabilityHost(
        paths=host.paths,
        servers=(editor.EditorServer(cwd=root, allowed_roots=[root]),),
        file_history=history,
    )
    try:
        for tool, args in (
            ("edit", {"old_string": "before", "new_string": "after"}),
            ("apply_patch", {"patch": "@@ -1 +1 @@\n-before\n+after\n"}),
        ):
            result = await editor_host.call(
                "editor", tool, dict(file_path=file.name, **args), principal="owner"
            )
            assert file.read_text() == "after\n"
            await history.restore(
                editor_host, "owner", result.meta["openagent/checkpoint"]
            )
            assert file.read_text() == "before\n"
    finally:
        await editor_host.close()


@pytest.mark.asyncio
async def test_bad_key_limits_and_failed_writes_do_not_evict_a_usable_checkpoint(local):
    root, host, history = local
    with pytest.raises(HostError):
        await history.preview(host, "owner", "unknown")
    history.max_bytes = 12
    history.keep = 1
    key = (await write(host, "first")).meta["openagent/checkpoint"]
    assert (await write(host, "x" * 13)).is_error
    failed = await host.call(
        "filesystem",
        "edit_file",
        {"path": "example.txt", "edits": [{"oldText": "missing", "newText": "new"}]},
        principal="owner",
    )
    assert failed.is_error
    assert (await history.preview(host, "owner", key))[2] == b"first"
    assert (root / "example.txt").read_text() == "first"


@pytest.mark.asyncio
async def test_changes_during_seal_cannot_be_rolled_back(local, monkeypatch):
    root, host, _history = local
    call = host._servers["filesystem"].call

    async def concurrent(tool, args):
        result = await call(tool, args)
        (root / "example.txt").write_text("human")
        return result

    monkeypatch.setattr(host._servers["filesystem"], "call", concurrent)
    result = await write(host, "new")
    assert not result.is_error
    assert "openagent/checkpoint" not in result.meta
    assert result.meta["openagent/checkpoint_unavailable"]
    assert (root / "example.txt").read_text() == "human"
