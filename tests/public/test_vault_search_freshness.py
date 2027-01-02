"""The external file tool and the native search tool share only the vault."""
import pytest

from openagent_core.memory.vault.service import VaultService
from openagent_core.mcp.servers.vault_gate import handlers


@pytest.mark.asyncio
async def test_file_tool_changes_reach_the_next_search(tmp_path, monkeypatch):
    root = tmp_path / "notes"
    root.mkdir()
    service = VaultService(root, index_path=tmp_path / "index.db")
    monkeypatch.setattr(handlers, "get_service", lambda: service)
    try:
        assert not (await handlers.vault_search("ferry"))["count"]
        path = root / "ferry.md"
        path.write_text("# Ferry\n\nThe code is silverleaf.")
        hits = await handlers.vault_search("silverleaf")
        assert [row["path"] for row in hits["results"]] == ["ferry.md"]
        path.write_text("# Ferry\n\nChanged to bluebell.")
        assert not (await handlers.vault_search("silverleaf"))["count"]
        assert (await handlers.vault_search("bluebell"))["count"] == 1
        path.unlink()
        assert not (await handlers.vault_search("ferry", search_type="filename"))["count"]
    finally:
        await service.close()
