"""The MongoDB vault adapter accepts every runtime that satisfies its pin."""

import importlib
import sys
from unittest import mock

import pytest

pytest.importorskip("pymongo")

from openagent_core.memory.vault import document_store


def test_mongodb_vault_imports_with_a_runtime_without_lexical_form(monkeypatch):
    # openagent-storage-mongodb requires openagent-core==1.2.0b1, which every
    # 1.2.0b1+vault preview satisfies. Previews before vault.6 have no
    # lexical_form, so the adapter normalizes search words without it.
    monkeypatch.delattr(document_store, "lexical_form")
    with mock.patch.dict(sys.modules):
        for name in [name for name in sys.modules if name.split(".")[0] == "openagent_storage_mongodb"]:
            del sys.modules[name]
        vault = importlib.import_module("openagent_storage_mongodb.vault")
        terms = vault.MongoDocumentVault._search_terms("ΟΔΟΣ οδος Straße STRAßE")
    assert terms == ("οδοσ", "straße")
