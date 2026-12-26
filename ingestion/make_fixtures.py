"""Deterministic synthetic dataset generator mimicking Kaggle, IBM, and open gov feeds.

No real PII, no Kaggle credentials, and zero external downloads required.
Intentionally injects blanks, duplicate rows, malformed rows (for DLQ tests),
and IBM post-event leakage columns (to prove ingestion blocks them).
"""

from __future__ import annotations

import csv
import random
from pathlib import Path

REGIONS = ["North", "South", "East", "West"]
PLANS = ["Fiber", "DSL", "Basic", "None"]
PAYMENTS = ["Electronic check", "Credit card", "Bank transfer", "Mailed check"]
CONTRACTS = ["Month-to-month", "One year", "Two year"]


def _sample_churn_prob(tenure: int, monthly: float, tickets: int, contract: str) -> float:
    score = 0.0
    score += 1.0 if contract == "Month-to-month" else (0.1 if contract == "One year" else -0.6)
    score += 0.018 * (monthly - 65.0)
    score += 0.35 * tickets
    score -= 0.032 * tenure
    return 1.0 / (1.0 + pow(2.718281828, -score))


def generate_source_csvs(output_dir: Path, seed: int = 42, scale: float = 1.0) -> dict[str, Path]:
    """Generate three raw-shaped CSV files simulating distinct public sources."""
    output_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    paths: dict[str, Path] = {}

    n_kaggle = max(120, int(900 * scale))
    kaggle_path = output_dir / "kaggle_telco_synthetic.csv"
    with kaggle_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=[
                "customerID",
                "tenure",
                "MonthlyCharges",
                "TotalCharges",
                "SupportTickets",
                "Contract",
                "InternetService",
                "PaymentMethod",
                "Churn",
            ],
        )
        writer.writeheader()
        sample_dup_row: dict[str, object] | None = None
        for idx in range(1, n_kaggle + 1):
            tenure = rng.randint(1, 72)
            monthly = round(rng.uniform(22.0, 118.0), 2)
            tickets = rng.choices([0, 1, 2, 3, 4], weights=[40, 28, 17, 10, 5])[0]
            contract = rng.choices(CONTRACTS, weights=[52, 26, 22])[0]
            plan = rng.choice(PLANS)
            payment = rng.choice(PAYMENTS)
            churn = 1 if rng.random() < _sample_churn_prob(tenure, monthly, tickets, contract) else 0
            total = " " if rng.random() < 0.05 else f"{round(tenure * monthly + rng.uniform(-15, 25), 2):.2f}"
            row = {
                "customerID": f"KT-{idx:05d}",
                "tenure": tenure,
                "MonthlyCharges": monthly,
                "TotalCharges": total,
                "SupportTickets": tickets,
                "Contract": contract,
                "InternetService": plan,
                "PaymentMethod": payment,
                "Churn": "Yes" if churn else "No",
            }
            writer.writerow(row)
            if idx == 10:
                sample_dup_row = row
            if idx % 90 == 0 and sample_dup_row is not None:
                writer.writerow(sample_dup_row)  # deliberate duplicate
            if idx % 180 == 0:
                writer.writerow(
                    {
                        "customerID": "",  # missing key -> routed to DLQ
                        "tenure": "BAD_NUM",
                        "MonthlyCharges": monthly,
                        "TotalCharges": total,
                        "SupportTickets": tickets,
                        "Contract": contract,
                        "InternetService": plan,
                        "PaymentMethod": payment,
                        "Churn": "MAYBE",
                    }
                )
    paths["kaggle_telco"] = kaggle_path

    n_ibm = max(100, int(700 * scale))
    ibm_path = output_dir / "ibm_telco_synthetic.csv"
    with ibm_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=[
                "Customer ID",
                "Tenure Months",
                "Monthly Charges",
                "Total Charges",
                "Support Calls",
                "Contract",
                "Internet Type",
                "Payment Method",
                "State",
                "Churn Value",
                # Post-event leakage columns — MUST be stripped by ingestion
                "Churn Score",
                "Churn Reason",
                "Churn Label",
                "Customer Status",
            ],
        )
        writer.writeheader()
        for idx in range(1, n_ibm + 1):
            tenure = rng.randint(1, 70)
            monthly = round(rng.uniform(25.0, 125.0), 2)
            tickets = rng.choices([0, 1, 2, 3, 4], weights=[35, 28, 19, 12, 6])[0]
            contract = rng.choices(CONTRACTS, weights=[50, 27, 23])[0]
            churn = 1 if rng.random() < _sample_churn_prob(tenure, monthly, tickets, contract) else 0
            total = "" if rng.random() < 0.04 else f"{round(tenure * monthly + rng.uniform(-10, 20), 2):.2f}"
            row = {
                "Customer ID": f"IBM-{idx:05d}",
                "Tenure Months": tenure,
                "Monthly Charges": monthly,
                "Total Charges": total,
                "Support Calls": tickets,
                "Contract": contract,
                "Internet Type": rng.choice(PLANS),
                "Payment Method": rng.choice(PAYMENTS),
                "State": rng.choice(REGIONS),
                "Churn Value": churn,
                "Churn Score": rng.randint(65, 99) if churn else rng.randint(5, 45),
                "Churn Reason": "Competitor offer" if churn else "",
                "Churn Label": "Yes" if churn else "No",
                "Customer Status": "Churned" if churn else "Stayed",
            }
            writer.writerow(row)
            if idx % 140 == 0:
                writer.writerow(row)  # deliberate duplicate
            if idx % 230 == 0:
                writer.writerow({**row, "Customer ID": f"IBM-BAD-{idx}", "Churn Value": "invalid"})
    paths["ibm_telco"] = ibm_path

    n_gov = max(80, int(450 * scale))
    gov_path = output_dir / "open_gov_regional_synthetic.csv"
    with gov_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=[
                "entity_code",
                "tenure_years",
                "avg_fee",
                "cum_fee",
                "complaints",
                "agreement_type",
                "tier",
                "billing_mode",
                "region_code",
                "exited_flag",
            ],
        )
        writer.writeheader()
        for idx in range(1, n_gov + 1):
            # Deliberate distribution shift (shorter tenure, higher fee) for drift report visibility
            tenure_years = round(rng.uniform(0.2, 3.2), 2)
            monthly = round(rng.uniform(55.0, 145.0), 2)
            tickets = rng.choices([0, 1, 2, 3, 4, 5], weights=[22, 24, 22, 16, 10, 6])[0]
            contract = rng.choices(CONTRACTS, weights=[72, 18, 10])[0]
            churn = 1 if rng.random() < _sample_churn_prob(int(tenure_years * 12), monthly, tickets, contract) else 0
            writer.writerow(
                {
                    "entity_code": f"GOV-{idx:05d}",
                    "tenure_years": tenure_years,
                    "avg_fee": monthly,
                    "cum_fee": "" if rng.random() < 0.08 else f"{round(tenure_years * 12 * monthly, 2):.2f}",
                    "complaints": tickets,
                    "agreement_type": contract,
                    "tier": rng.choice(["Fiber", "DSL", "Basic"]),
                    "billing_mode": rng.choice(["Electronic check", "Bank transfer"]),
                    "region_code": rng.choice(["North", "West"]),
                    "exited_flag": churn,
                }
            )
    paths["open_gov_regional"] = gov_path
    return paths
