from openagent_core.contracts import ModelCatalog, ModelCatalogManagement
from openagent_core.module_adapters import NativeCapabilityDescriptor


class ModelsDescriptor(NativeCapabilityDescriptor):
    def validate(self, config):
        super().validate(config)
        if config.options.get("backend", "legacy") not in {"legacy", "host"}:
            raise ValueError("Unknown model catalog backend")

    def required_services_for(self, config):
        if config.options.get("backend") == "host":
            return self.required_services | {ModelCatalogManagement}
        return self.required_services

    async def prepare(self, context):
        if context.config.options.get("backend") == "host":
            from .host import HostModelsModule
            return HostModelsModule(context)
        return await super().prepare(context)


descriptor = ModelsDescriptor(
    id="models", version="1.1.0b2", native_sources=("model-manager",),
    source_names={"model-manager": "models"}, prompt_rule_ids=("module.models",),
    required_services=frozenset({ModelCatalog}),
)

__all__ = ["descriptor"]
