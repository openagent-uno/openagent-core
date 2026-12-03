"""The Models module backed by an authenticated host catalog."""

from __future__ import annotations

from copy import deepcopy

from jsonschema import Draft202012Validator

from openagent_core.capabilities import FunctionSource, ToolDefinition
from openagent_core.contracts import ModelCatalog, ModelCatalogManagement, ResourceRef
from openagent_core.modules import (
    CapabilityContribution,
    ModuleContribution,
    ServiceBinding,
)

IDENTIFIER = {"type": "string", "minLength": 1, "maxLength": 200}
OPTIONAL_TEXT = {"type": ["string", "null"], "maxLength": 2048}
PROVIDER_FIELDS = {
    "name": IDENTIFIER,
    "base_url": OPTIONAL_TEXT,
    "framework": IDENTIFIER,
    "credential_ref": OPTIONAL_TEXT,
    "enabled": {"type": "boolean"},
}
MODEL_FIELDS = {
    "model": IDENTIFIER,
    "display_name": OPTIONAL_TEXT,
    "kind": IDENTIFIER,
    "enabled": {"type": "boolean"},
}
PROVIDER_PUBLIC = {
    "id",
    "name",
    "base_url",
    "framework",
    "enabled",
    "configured_model_count",
}
MODEL_PUBLIC = {
    "id",
    "provider_id",
    "runtime_id",
    "model",
    "display_name",
    "kind",
    "enabled",
}


def _public(row, fields):
    return {key: row[key] for key in fields if key in row}


class HostModelTools(FunctionSource):
    def __init__(self, runtime, catalog, management):
        self.runtime, self.catalog, self.management = runtime, catalog, management
        definitions, functions = [], {}
        provider_id, model_id = {"provider_id": IDENTIFIER}, {"model_id": IDENTIFIER}
        operations = [
            (
                "list_providers",
                "List configured providers without credentials.",
                {},
                (),
                "provider.read",
            ),
            ("list_models", "List configured models.", {}, (), "model.list"),
            (
                "add_provider",
                "Register a provider using a host credential reference.",
                PROVIDER_FIELDS,
                ("name",),
                "provider.write",
            ),
            (
                "update_provider",
                "Update a provider by ID.",
                {**PROVIDER_FIELDS, **provider_id},
                ("provider_id",),
                "provider.write",
            ),
            (
                "remove_provider",
                "Remove a provider by ID.",
                provider_id,
                ("provider_id",),
                "provider.write",
            ),
            (
                "add_model",
                "Register a model under an existing provider.",
                {**MODEL_FIELDS, **provider_id},
                ("provider_id", "model"),
                "model.write",
            ),
            (
                "update_model",
                "Update a model by ID.",
                {**MODEL_FIELDS, **model_id},
                ("model_id",),
                "model.write",
            ),
            (
                "remove_model",
                "Remove a model by ID.",
                model_id,
                ("model_id",),
                "model.write",
            ),
        ]
        for verb, description, properties, required, action in operations:
            name = "model_manager_" + verb
            definitions.append(
                ToolDefinition(
                    name,
                    description,
                    {
                        "type": "object",
                        "properties": deepcopy(properties),
                        "required": list(required),
                        "additionalProperties": False,
                    },
                )
            )
            functions[name] = self._handler(verb, action)
        self._schemas = {
            definition.name: Draft202012Validator(definition.input_schema)
            for definition in definitions
        }
        super().__init__(tuple(definitions), functions)

    def validate_tool_arguments(self, name, arguments):
        errors = self._schemas[name].iter_errors(arguments)
        if next(errors, None) is not None:
            raise ValueError("Invalid arguments for the host model catalog")

    async def call_tool(self, name, arguments, context):
        self.validate_tool_arguments(name, arguments)
        return await super().call_tool(name, arguments, context)

    def _handler(self, verb, action):
        async def invoke(args, context):
            target = ResourceRef("agent", context.tenant_id, context.agent_id)
            await self.runtime.authorize(
                context, action, target, audience=context.audience
            )
            result = await self._execute(verb, args, context)
            if not action.endswith(".write"):
                await self.runtime.authorize(
                    context, action, target, audience=context.audience
                )
            return result

        return invoke

    async def _execute(self, verb, args, context):
        if verb == "list_providers":
            return [
                _public(row, PROVIDER_PUBLIC)
                for row in await self.management.providers(context)
            ]
        if verb == "list_models":
            return [
                _public(row, MODEL_PUBLIC)
                for row in await self.catalog.list_models(context)
            ]
        if verb == "add_provider":
            return _public(
                await self.management.create_provider(context, args), PROVIDER_PUBLIC
            )
        if verb == "update_provider":
            ident = args.pop("provider_id")
            return _public(
                await self.management.update_provider(context, ident, args),
                PROVIDER_PUBLIC,
            )
        if verb == "remove_provider":
            await self.management.delete_provider(context, args["provider_id"])
            return {"ok": True}
        if verb == "add_model":
            return _public(
                await self.management.create_model(context, args), MODEL_PUBLIC
            )
        if verb == "update_model":
            ident = args.pop("model_id")
            return _public(
                await self.management.update_model(context, ident, args), MODEL_PUBLIC
            )
        await self.management.delete_model(context, args["model_id"])
        return {"ok": True}


class HostModelsModule:
    def __init__(self, context):
        self.context = context
        self.tools = HostModelTools(
            context.runtime,
            context.services.require(ModelCatalog),
            context.services.require(ModelCatalogManagement),
        )

    async def start(self):
        expose_tools = "agent_tools" in self.context.config.surfaces
        return ModuleContribution(
            services=(ServiceBinding("models.service", self),),
            capabilities=(
                CapabilityContribution(
                    "models", self.tools, self.tools, "Model catalog"
                ),
            )
            if expose_tools
            else (),
        )

    async def inspect_tools(self, context):
        return await self.tools.discover(context)

    async def call(self, source_name, tool_name, arguments, context):
        if source_name not in {"models", "model-manager"}:
            raise LookupError(source_name)
        return await self.tools.call_tool(tool_name, arguments, context)

    async def reconfigure(self, config):
        if config != self.context.config:
            raise RuntimeError(
                "Model catalog configuration changes use an atomic graph replacement"
            )
        return await self.start()

    async def drain(self):
        pass

    async def close(self):
        pass
