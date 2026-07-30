from maxwell_filter import ComputeReceipt, ModelSpec, UsageEvent


def test_usage_event_marks_compute_as_estimated() -> None:
    event = UsageEvent.estimate(
        ModelSpec(name="small-model", active_params=1_000_000_000),
        input_tokens=100,
        output_tokens=20,
        latency_ms=850,
    )

    assert event.estimated_flops == 240_000_000_000
    assert event.latency_ms == 850


def test_receipt_round_trip_and_tamper_detection() -> None:
    event = UsageEvent.estimate(
        ModelSpec(name="small-model", active_params=1_000_000_000),
        input_tokens=10,
        output_tokens=2,
    )
    receipt = ComputeReceipt.create(
        request_id="req_1",
        client_id="client_a",
        backend="ollama",
        model=ModelSpec(name="small-model", active_params=1_000_000_000),
        usage=event,
        response="hello",
    )

    receipt.sign("shared-secret")
    assert receipt.verify("shared-secret")
    receipt.response_hash = "tampered"
    assert not receipt.verify("shared-secret")
