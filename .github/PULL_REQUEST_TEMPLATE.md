## Summary

- What problem or phase does this PR address?
- Which components are affected (`docs/`, `ingestion/`, `processing/`, `ml/`, `exporters/`, `dashboard/`, `infra/`, `tests/`)?

## Checklist

- [ ] Code and documentation are in English.
- [ ] No raw datasets, DB volumes, model binaries, or secrets are committed.
- [ ] Any cleansing or ML table change preserves `(run_id, pipeline_version)` composite PKs and append-only guards.
- [ ] `make ci` (`docker compose config --quiet`, `ruff check .`, `pytest -q`) passes locally.
- [ ] Relevant ADRs or `docs/data-dictionary.md` updated if architecture changed.
