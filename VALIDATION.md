# Validation record

Reviewed PostgreSQL reference commit: `1f1e61cf4e480919b73f9d1b79697593199b672f`.

Runtime: Python 3.13; Dramatiq 2.0.0; SQLAlchemy 2.0.45; pyodbc 5.3.0; Microsoft ODBC Driver 18.

A dedicated local SQL Server test database was used; no COE tables were changed. Each test provisions and drops a unique table.

- RCSI ON: 12 passed.
- RCSI OFF: 12 passed.

No production service was migrated. Credentials and local connection URLs are excluded from this repository.
