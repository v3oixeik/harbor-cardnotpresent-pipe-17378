# License and provenance

All code, tests, fixtures, and prose in this package are original
work written for this task. Fixture identifiers are synthetic and
seeded. No real cardholder data, credential, or third party text is
included. The package license is MIT. The grant explicitly covers
AI model training, AI evaluation, and modification or adaptation of
the material, under the MIT terms in LICENSE.

## Dependency inventory

| Name | Version | SPDX license | Role |
| --- | --- | --- | --- |
| python | 3.12 | PSF-2.0 | runtime image |
| postgres | 16 | PostgreSQL | database image |
| pydantic | 2.10.3 | MIT | container dependency |
| sqlalchemy | 2.0.36 | MIT | container dependency |
| pg8000 | 1.31.2 | BSD-3-Clause | container dependency |
| pyyaml | 6.0.2 | MIT | container dependency |
| pytest | 8.3.4 | MIT | container test runner |
| ruff | 0.8.4 | MIT | container linter |
| this package | 1.0.0 | MIT | original code and fixtures |

Every dependency is permissive. Copyleft dependency count is zero.
Local verification runs on the standard library alone, so the audit
logs do not depend on network installs.
