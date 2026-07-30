"""
Maxwell Filter — token-saving firewall for LLM APIs.

The filter project keeps the practical gateway pieces from the original
Maxwell codebase: authentication, rate limits, heuristic pruning, backend
adapters, client helpers, and live stats.
"""

from __future__ import annotations

__version__ = "0.2.0"

from .auth import APIKeyStore, generate_api_key, verify_hmac
from .backends import Backend, OllamaBackend, SimulatedBackend, get_backend
from .client import MaxwellAPIError, MaxwellClient
from .config import MaxwellConfig
from .filters import BloomFilter, entropy_gate, regex_gate, repetition_gate, shannon_entropy
from .models import Decision, FunnelStats, Task
from .metering import ComputeReceipt, ModelSpec, UsageEvent
from .proxy import PruningProxy
from .qos import ClientBucketManager, TokenBucket

__all__ = [
    "APIKeyStore",
    "Backend",
    "BloomFilter",
    "ClientBucketManager",
    "ComputeReceipt",
    "Decision",
    "FunnelStats",
    "MaxwellAPIError",
    "MaxwellClient",
    "MaxwellConfig",
    "ModelSpec",
    "OllamaBackend",
    "PruningProxy",
    "SimulatedBackend",
    "Task",
    "TokenBucket",
    "UsageEvent",
    "__version__",
    "entropy_gate",
    "generate_api_key",
    "get_backend",
    "regex_gate",
    "repetition_gate",
    "shannon_entropy",
    "verify_hmac",
]
