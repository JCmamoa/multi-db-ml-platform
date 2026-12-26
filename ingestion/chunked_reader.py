"""Bounded-memory chunked ingestion with leakage blocking, idempotency, and DLQ routing."""

from __future__ import annotations

import csv
import hashlib
import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

FORBIDDEN_LEAKAGE_COLUMNS: frozenset[str] = frozenset(
    {
        "Churn Score",
        "Churn Reason",
        "Churn Label",
        "Customer Status",
    }
)

CONTRACT_MONTHS_MAP = {
    "Month-to-month": 1.0,
    "One year": 12.0,
    "Two year": 24.0,
}

CHURN_MAP = {
    "yes": 1,
    "1": 1,
    "true": 1,
    "no": 0,
    "0": 0,
    "false": 0,
}


class LeakageError(ValueError):
    """Raised if a forbidden post-event column is mapped into canonical features."""


@dataclass(frozen=True)
class SourceMapping:
    source_id: str
    customer_id: str
    tenure_months: str
    monthly_charges: str
    total_charges: str
    support_tickets: str
    contract: str
    plan_type: str
    payment_method: str
    region: str | None
    churn: str
    tenure_multiplier: float = 1.0


SOURCE_MAPPINGS: dict[str, SourceMapping] = {
    "kaggle_telco": SourceMapping(
        source_id="kaggle_telco",
        customer_id="customerID",
        tenure_months="tenure",
        monthly_charges="MonthlyCharges",
        total_charges="TotalCharges",
        support_tickets="SupportTickets",
        contract="Contract",
        plan_type="InternetService",
        payment_method="PaymentMethod",
        region=None,
        churn="Churn",
        tenure_multiplier=1.0,
    ),
    "ibm_telco": SourceMapping(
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
        tenure_multiplier=1.0,
    ),
    "open_gov_regional": SourceMapping(
        source_id="open_gov_regional",
        customer_id="entity_code",
        tenure_months="tenure_years",
        monthly_charges="avg_fee",
        total_charges="cum_fee",
        support_tickets="complaints",
        contract="agreement_type",
        plan_type="tier",
        payment_method="billing_mode",
        region="region_code",
        churn="exited_flag",
        tenure_multiplier=12.0,
    ),
}


@dataclass
class BatchIngestSummary:
    source_id: str
    batch_id: str
    file_checksum_sha256: str
    rows_received: int = 0
    rows_normalized: int = 0
    rows_rejected: int = 0
    duplicates_skipped: int = 0
    blocked_leakage_columns: list[str] = field(default_factory=list)


def sha256_file(path: Path, chunk_bytes: int = 65536) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while block := fh.read(chunk_bytes):
            digest.update(block)
    return digest.hexdigest()


def iter_csv_chunks(path: Path, chunk_size: int = 200) -> Iterator[list[tuple[int, dict[str, str]]]]:
    """Stream CSV rows in bounded-memory chunks without loading the whole file."""
    if chunk_size < 1:
        raise ValueError("chunk_size must be >= 1")
    with path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        chunk: list[tuple[int, dict[str, str]]] = []
        for row_num, row in enumerate(reader, start=1):
            chunk.append((row_num, row))
            if len(chunk) >= chunk_size:
                yield chunk
                chunk = []
        if chunk:
            yield chunk


def _parse_float(value: str | None) -> float | None:
    if value is None:
        return None
    cleaned = value.strip()
    if cleaned == "":
        return None
    return float(cleaned)


def _validate_mapping_leakage(mapping: SourceMapping) -> None:
    mapped_cols = {
        mapping.customer_id,
        mapping.tenure_months,
        mapping.monthly_charges,
        mapping.total_charges,
        mapping.support_tickets,
        mapping.contract,
        mapping.plan_type,
        mapping.payment_method,
        mapping.churn,
    }
    if mapping.region:
        mapped_cols.add(mapping.region)
    overlap = mapped_cols & FORBIDDEN_LEAKAGE_COLUMNS
    if overlap:
        raise LeakageError(f"Mapping for {mapping.source_id} references forbidden columns: {sorted(overlap)}")


def normalize_row(raw_row: dict[str, str], mapping: SourceMapping, batch_id: str) -> tuple[dict[str, Any], list[str]]:
    """Normalize one raw CSV row to the Bronze canonical contract and strip forbidden columns."""
    _validate_mapping_leakage(mapping)
    blocked = sorted(col for col in raw_row if col in FORBIDDEN_LEAKAGE_COLUMNS)

    customer_id = (raw_row.get(mapping.customer_id) or "").strip()
    if not customer_id:
        raise ValueError("Missing customer_id")

    raw_churn = (raw_row.get(mapping.churn) or "").strip().lower()
    if raw_churn not in CHURN_MAP:
        raise ValueError(f"Invalid churn label: {raw_churn!r}")
    churn = CHURN_MAP[raw_churn]

    tenure_raw = _parse_float(raw_row.get(mapping.tenure_months))
    tenure_months = tenure_raw * mapping.tenure_multiplier if tenure_raw is not None else None
    monthly_charges = _parse_float(raw_row.get(mapping.monthly_charges))
    total_charges = _parse_float(raw_row.get(mapping.total_charges))
    support_tickets = _parse_float(raw_row.get(mapping.support_tickets))
    contract_str = (raw_row.get(mapping.contract) or "").strip()
    contract_months = CONTRACT_MONTHS_MAP.get(contract_str)
    plan_type = (raw_row.get(mapping.plan_type) or "").strip() or None
    payment_method = (raw_row.get(mapping.payment_method) or "").strip() or None
    region = (raw_row.get(mapping.region) or "").strip() or None if mapping.region else None

    canonical_payload = {
        "source_id": mapping.source_id,
        "customer_id": customer_id,
        "tenure_months": tenure_months,
        "monthly_charges": monthly_charges,
        "total_charges": total_charges,
        "support_tickets": support_tickets,
        "contract_months": contract_months,
        "plan_type": plan_type,
        "payment_method": payment_method,
        "region": region,
        "churn": churn,
    }
    record_hash = hashlib.sha256(
        json.dumps(canonical_payload, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()
    return {"batch_id": batch_id, "record_hash": record_hash, **canonical_payload}, blocked
