# Security Policy

## Supported Versions

Only the latest commit on `main` is actively maintained.

## Reporting a Vulnerability

If you discover a security vulnerability, credential leak, or unsafe configuration:

1. **Do not** open a public issue with exploit details or secret values.
2. Open a private security advisory on GitHub (`Security` -> `Report a vulnerability` on `https://github.com/JCmamoa/multi-db-ml-platform`).
3. Include affected files, reproduction steps, and suggested remediation if available.

## Security Hygiene in This Repository

- `.env`, `kaggle.json`, `.kaggle/`, private keys, and local DB volumes are excluded via `.gitignore`.
- Docker images run as a non-root user (`appuser`, UID `10001`).
- Network isolation in `infra/docker-compose.yml` prevents the `dashboard` service from accessing `extracted_db` or `raw_db`.
- Placeholder values in `.env.example` must always be replaced before any staging or production deployment.
