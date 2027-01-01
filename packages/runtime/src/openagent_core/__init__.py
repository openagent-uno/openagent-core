"""OpenAgent's dependency-free embedding API.

Optional engine, provider, gateway and storage implementations are imported only
when selected by the host. Importing this package performs no I/O.
"""
from .contracts import (PrincipalRef, ExecutionContext, CapabilityLease, ResourceRef,
    AutomationRunKind, AutomationRunCancellationStore,
    RunRequest, RunAdmissionReadiness, RunAdmissionPending, WorkerLeaseExpired, AcceptedRunRequest, RunRecord, RunEvent, RunEventPage, RunFinalAnswer, RunReplayReader, Authorizer, IdentityDirectory, RuntimeStore,
    ModelCatalog, ModelCatalogManagement, CredentialResolver, DelegationService, IdempotencyConflict, SessionRef, SessionStore)
from .runtime import Runtime, RuntimeSettings, RuntimeServices, RunContextBinding, deferred_admission_requested
from .memory.vault.document_store import DocumentVault
from .provider_history import ProviderHistory, ProviderHistoryMessage
from .provider_admission import ProviderAccount, ProviderRoute, ProviderAdmission
from .run_models import RunModelLease, RunModelRequestHeaders, RunModelResolver, current_run_model
from .deliveries import ConfirmedDelivery
from .result_attribution import ResultAttribution
from .capabilities import (CapabilityCatalog, CapabilitySource, ToolExecutor,
    ToolDefinition, ToolDescriptor, FunctionSource, CapabilityUnavailable, TransientToolTransportError, NetworkEgressDenied)
from .capability_decisions import (CapabilityDecision, CapabilityDecisionHandoff, CapabilityDecisionHost,
    CapabilityDecisionOption, CapabilityDecisionPrompt, CapabilityDecisionReceipt, CapabilityDecisionRequest,
    CapabilityDecisionResponse, CapabilityDecisionUnavailable, authorize_live_capability_decision,
    handoff_capability_decision, request_capability_decision, request_tool_capability_decision)
from .extensions import EngineExtensions
from .tool_scope import capability_scope
from .discovery import DISCOVERY_PRESENTATION_API_VERSION, DiscoveryPresentation
from .notifications import NotificationCapability, NotificationRequest, NotificationSink
from .channel_messages import ChannelDestination, ChannelMessageCapability, ChannelMessageRequest, ChannelMessageSink
from .speech_synthesis import SpeechSynthesisCapability
from .modules import (MODULE_API_VERSION, MODULE_SURFACES, CapabilityContribution,
    ModuleCatalog, ModuleConfig, ModuleContext, ModuleContribution, ModuleDescriptor,
    ModuleInstance, ModuleMigration, ModuleReconfigurationError, ModuleReferenceConflict,
    ModuleReferenceInspector, ModuleResolutionError,
    ModuleStatus, ReconfigureReceipt, RuntimeProfile, ServiceBinding, ServiceRegistry)

from .operation_requirements import OperationResumeOptions, OperationSignal

__version__ = '1.2.18'
__all__ = ['Runtime','RuntimeSettings','RuntimeServices','RunContextBinding','ProviderHistory','ProviderHistoryMessage','ProviderAccount','ProviderRoute','ProviderAdmission','PrincipalRef','ExecutionContext',
    'CapabilityLease','ResourceRef','RunRequest','RunAdmissionReadiness','RunAdmissionPending','WorkerLeaseExpired','deferred_admission_requested','AcceptedRunRequest','RunRecord','RunEvent','RunEventPage','RunFinalAnswer','RunReplayReader','Authorizer','ConfirmedDelivery',
    'AutomationRunKind','AutomationRunCancellationStore',
    'RunModelLease','RunModelRequestHeaders','RunModelResolver','current_run_model','ResultAttribution',
    'IdentityDirectory','RuntimeStore','SessionRef','SessionStore','ModelCatalog','ModelCatalogManagement','DocumentVault','CredentialResolver','DelegationService',
    'CapabilityCatalog','capability_scope','CapabilitySource','ToolExecutor','ToolDefinition','ToolDescriptor',
    'CapabilityDecision','CapabilityDecisionHandoff','CapabilityDecisionHost','CapabilityDecisionOption','CapabilityDecisionPrompt',
    'CapabilityDecisionReceipt','CapabilityDecisionRequest','CapabilityDecisionResponse','CapabilityDecisionUnavailable',
    'authorize_live_capability_decision','handoff_capability_decision','request_capability_decision','request_tool_capability_decision',
    'FunctionSource','CapabilityUnavailable','TransientToolTransportError','NetworkEgressDenied','IdempotencyConflict','EngineExtensions',
    'DISCOVERY_PRESENTATION_API_VERSION','DiscoveryPresentation',
    'NotificationCapability','NotificationRequest','NotificationSink',
    'ChannelDestination','ChannelMessageCapability','ChannelMessageRequest','ChannelMessageSink',
    'SpeechSynthesisCapability',
    'MODULE_API_VERSION','MODULE_SURFACES','CapabilityContribution','ModuleCatalog','ModuleConfig',
    'ModuleContext','ModuleContribution','ModuleDescriptor','ModuleInstance','ModuleMigration',
    'ModuleReconfigurationError','ModuleReferenceConflict','ModuleReferenceInspector',
    'ModuleResolutionError','ModuleStatus','ReconfigureReceipt',
    'RuntimeProfile','ServiceBinding','ServiceRegistry','OperationResumeOptions','OperationSignal']
