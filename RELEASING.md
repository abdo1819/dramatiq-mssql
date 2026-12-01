# Release procedure

1. Update `pyproject.toml`, `__version__`, CHANGELOG and the validation record consistently.
2. Run required integration tests with RCSI ON and OFF. Run the compatibility matrix in CI; inspect failed or skipped jobs rather than assuming workflow definitions are evidence.
3. Run Ruff, build wheel and source distribution, and run `twine check`.
4. Install the wheel in a clean environment and verify CLI, imports and actual worker execution. Inspect archive contents for credentials or unrelated files.
5. Review schema changes on a backed-up disposable clone before applying them to real data. Quiesce old workers for a schema upgrade.
6. Publish a release candidate first; record target workload throughput, pickup latency, database load and recovery behavior. Numbers from a laptop are not a production capacity guarantee.
7. Configure a PyPI trusted publisher for this repository, `.github/workflows/publish.yml`, and the protected `pypi` environment. Manually trigger Publish release. It waits for the reusable test/package workflow before upload.
8. After successful upload, create the matching release/tag and verify installation from the registry.

No credentials or API tokens belong in source or command-line arguments. Do not publish under an organization or project identity without its authorization. PyPI name availability and trusted-publisher ownership are external release prerequisites.
