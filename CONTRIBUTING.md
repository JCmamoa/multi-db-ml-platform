# Contributing

Thanks for your interest in contributing to **multi-db-ml-platform**!

## Development Workflow

1. Fork the repository and create a feature branch from `main`.
2. Set up a local environment:
   ```bash
   cp .env.example .env
   python3 -m pip install -e ".[dev]"
   ```
3. Make focused changes following the repository architecture and ADRs (`docs/adr/`).
4. Ensure all checks pass before opening a pull request:
   ```bash
   make ci
   ```
5. Use Conventional Commits (`feat(...)`, `fix(...)`, `docs(...)`, `test(...)`, `ci:`).

## Non-Negotiable Architecture Rules

- **No heavy datasets or secrets in Git** (see `ADR-001`).
- **Keep the 3 databases isolated** (`extracted_db`, `raw_db`, `cleansing_db`; see `ADR-002`).
- **Every cleansing and ML output table must include `run_id` and `pipeline_version`** as part of its composite PK and leading index (see `ADR-003`).
- **Never disable append-only or promotion status lifecycle guards** to work around failing runs — create a new `run_id` instead.
- **All documentation and code must be written in English.**
