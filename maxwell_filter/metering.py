"""Small, auditable compute receipts for requests that pass the gateway."""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class ModelSpec:
    """Model metadata needed for a reproducible inference estimate."""

    name: str
    active_params: int
    precision: str = "fp16"


@dataclass(frozen=True)
class UsageEvent:
    """Observed token/latency data plus an explicitly labelled FLOPs estimate."""

    input_tokens: int
    output_tokens: int
    latency_ms: int = 0
    estimated_flops: float = 0.0

    @classmethod
    def estimate(
        cls,
        model: ModelSpec,
        *,
        input_tokens: int,
        output_tokens: int,
        latency_ms: int = 0,
    ) -> "UsageEvent":
        if input_tokens < 0 or output_tokens < 0 or latency_ms < 0:
            raise ValueError("token counts and latency must be non-negative")
        precision_factor = {
            "fp32": 2.0,
            "fp16": 1.0,
            "bf16": 1.0,
            "int8": 0.5,
            "int4": 0.25,
        }.get(model.precision.lower(), 1.0)
        processed_tokens = max(1, input_tokens + output_tokens)
        return cls(
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            latency_ms=latency_ms,
            estimated_flops=2.0 * model.active_params * processed_tokens * precision_factor,
        )


@dataclass
class ComputeReceipt:
    """Signed record of a completed gateway request.

    The receipt proves payload integrity when both parties share the signing
    secret. It does not prove hardware use, model quality, or market value.
    """

    request_id: str
    client_id: str
    backend: str
    model: ModelSpec
    usage: UsageEvent
    response_hash: str = ""
    timestamp: int = field(default_factory=lambda: int(time.time()))
    signature: str = ""

    @classmethod
    def create(
        cls,
        *,
        request_id: str,
        client_id: str,
        backend: str,
        model: ModelSpec,
        usage: UsageEvent,
        response: str = "",
    ) -> "ComputeReceipt":
        return cls(
            request_id=request_id,
            client_id=client_id,
            backend=backend,
            model=model,
            usage=usage,
            response_hash=hashlib.sha256(response.encode("utf-8")).hexdigest() if response else "",
        )

    def to_dict(self, *, include_signature: bool = True) -> dict[str, Any]:
        data = asdict(self)
        if not include_signature:
            data.pop("signature", None)
        return data

    def canonical_payload(self) -> str:
        return json.dumps(
            self.to_dict(include_signature=False),
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )

    def sign(self, secret: str) -> str:
        if not secret:
            raise ValueError("secret is required")
        self.signature = hmac.new(
            secret.encode("utf-8"),
            self.canonical_payload().encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        return self.signature

    def verify(self, secret: str) -> bool:
        if not secret or not self.signature:
            return False
        expected = hmac.new(
            secret.encode("utf-8"),
            self.canonical_payload().encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        return hmac.compare_digest(expected, self.signature)


__all__ = ["ComputeReceipt", "ModelSpec", "UsageEvent"]
