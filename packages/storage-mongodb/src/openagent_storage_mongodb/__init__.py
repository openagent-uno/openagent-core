"""Optional MongoDB adapters for authenticated embedding hosts."""

from .runtime import MongoRuntimeStore

__all__ = ["MongoRuntimeStore", "MongoDocumentVault", "MongoDocumentDreamQueue"]


def __getattr__(name):
    # A runtime-only installation does not need the Markdown parser.
    if name == "MongoDocumentVault":
        from .vault import MongoDocumentVault

        return MongoDocumentVault
    if name == "MongoDocumentDreamQueue":
        from .dream import MongoDocumentDreamQueue

        return MongoDocumentDreamQueue
    raise AttributeError(name)
