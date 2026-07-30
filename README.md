# Maxwell

**A lightweight request gateway and receipt layer for LLM APIs.**

Maxwell Filter sits in front of OpenAI-compatible APIs, Ollama, vLLM, or other
LLM backends. It blocks junk, repeated, low-signal, risky, or abusive requests
before they spend expensive inference tokens.

This repository is the merged continuation of Maxwell Filter and Maxwell
Meter. It keeps the parts that can be useful and audited today: gateway
controls, request filtering, usage events, and signed compute receipts.

Pricing markets, settlement, token economics, simulated TEE claims, and
hardware-proof claims are intentionally outside the supported core.

## Core Features

- HMAC API key authentication
- Per-client token bucket rate limits
- Bloom-filter blacklist checks
- Regex prompt-injection and secret-leak rules
- Shannon entropy gate for spam/junk detection
- Repetition and idle-loop detection
- Circuit breaker under load
- Streaming backend proxy for Ollama or simulated backends
- Health, stats, dashboard, and WebSocket stats endpoints
- Explicitly labelled inference-FLOPs estimates
- HMAC-signed compute receipts with response integrity hashes

## Metering boundary

`UsageEvent.estimate()` is a reproducible estimate based on model size, token
counts, and precision. It is not a hardware measurement. `ComputeReceipt`
records and signs that estimate so a caller can audit or reconcile gateway
activity without treating it as proof of model quality or physical compute.

```python
from maxwell_filter import ComputeReceipt, ModelSpec, UsageEvent

model = ModelSpec(name="local-7b", active_params=7_000_000_000)
usage = UsageEvent.estimate(model, input_tokens=120, output_tokens=30)
receipt = ComputeReceipt.create(
    request_id="req_123",
    client_id="client_a",
    backend="ollama",
    model=model,
    usage=usage,
    response="completed response",
)
receipt.sign("shared-secret")
assert receipt.verify("shared-secret")
```

## Install From Source

```bash
pip install -e ".[dev]"
```

## Run Tests

```bash
pytest -q
```

## Configuration Rules

```json
{
  "blacklist": ["admin_login", "DROP TABLE"],
  "patterns": ["(?i)ignore\\s+previous\\s+instructions"]
}
```

`regex_rules` is also accepted for backward compatibility.
