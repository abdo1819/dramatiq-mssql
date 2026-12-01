# Security and trust

Workers execute application-registered actors. Permit job INSERT/UPDATE only for trusted application identities. Do not accept arbitrary actor names or payloads directly from untrusted clients. Use Dramatiq's default JSON encoder or another explicitly reviewed safe encoder; never deserialize untrusted pickle.

Use TLS certificate validation for production ODBC connections. Use a migration identity for DDL, a separate runtime identity for SELECT/INSERT/UPDATE/DELETE on the broker/result tables, and restrict administrative CLI use. Result payloads and message bodies may contain sensitive application data; retention and database access controls apply.

Connection URLs are environment/configuration values, not CLI arguments. The CLI suppresses raw DBAPI errors, SQL parameters, and connection URLs. Operational broker errors are translated without printing the original DBAPI exception chain; callers using their own connection control their SQLAlchemy error/log configuration. Avoid SQL echo and parameter logging on sensitive queues.

A job can execute more than once following lease expiry or a crash. Use idempotency keys or deterministic external writes for operations that cannot safely repeat. Fencing SQL acknowledgements cannot revoke an already-running external operation.

Report vulnerabilities privately through the hosting repository's security reporting facility once enabled. Do not include live credentials or customer payloads in public issues.
