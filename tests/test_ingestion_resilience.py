"""Tests for chunked streaming ingestion, leakage blocking, DLQ routing, and resilience helpers."""

from __future__ import annotations

from pathlib import Path

import pytest

from ingestion.chunked_reader import LeakageError, SourceMapping, iter_csv_chunks, normalize_row
from ingestion.make_fixtures import generate_source_csvs
from processing.observability import CircuitBreaker, CircuitBreakerOpenError, retry_with_backoff


def test_ibm_leakage_columns_are_blocked_and_stripped() -> None:
    bad_mapping = SourceMapping(
        source_id="ibm_telco",
        customer_id="Customer ID",
        tenure_months="Tenure Months",
        monthly_charges="Monthly Charges",
        total_charges="Total Charges",
        support_tickets="Support Calls",
        contract="Contract",
        plan_type="Internet Type",
        payment_method="Payment Method",
        region="State",
        churn="Churn Score",  # forbidden post-event column!
    )
    row = {
        "Customer ID": "IBM-1",
        "Tenure Months": "12",
        "Monthly Charges": "50.0",
        "Total Charges": "600.0",
        "Support Calls": "1",
        "Contract": "One year",
        "Internet Type": "Fiber",
        "Payment Method": "Credit card",
        "State": "North",
        "Churn Value": "1",
        "Churn Score": "92",
    }
    with pytest.raises(LeakageError):
        normalize_row(row, bad_mapping, batch_id="b1")

    valid_mapping = SourceMapping(
        source_id="ibm_telco",
        customer_id="Customer ID",
        tenure_months="Tenure Months",
        monthly_charges="Monthly Charges",
        total_charges="Total Charges",
        support_tickets="Support Calls",
        contract="Contract",
        plan_type="Internet Type",
        payment_method="Payment Method",
        region="State",
        churn="Churn Value",
    )
    norm, blocked = normalize_row(row, valid_mapping, batch_id="b1")
    assert "Churn Score" in blocked
    assert "Churn Score" not in norm
    assert norm["churn"] == 1


def test_chunked_reader_respects_chunk_size(tmp_path: Path) -> None:
    paths = generate_source_csvs(tmp_path / "fx", seed=7, scale=0.2)
    chunks = list(iter_csv_chunks(paths["kaggle_telco"], chunk_size=25))
    assert len(chunks) > 1
    assert all(len(c) <= 25 for c in chunks)


def test_retry_with_backoff_recovers_after_transient_error() -> None:
    attempts = {"n": 0}

    @retry_with_backoff(max_attempts=3, base_delay=0.001, exceptions=(RuntimeError,))
    def flaky() -> str:
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise RuntimeError("transient")
        return "ok"

    assert flaky() == "ok"
    assert attempts["n"] == 3


def test_circuit_breaker_opens_after_threshold() -> None:
    cb = CircuitBreaker(failure_threshold=2, recovery_seconds=60.0)

    def boom() -> None:
        raise ValueError("downstream down")

    with pytest.raises(ValueError):
        cb.call(boom)
    assert cb.state == "closed"

    with pytest.raises(ValueError):
        cb.call(boom)
    assert cb.state == "open"

    with pytest.raises(CircuitBreakerOpenError):
        cb.call(boom)
