# Security policy

This toolkit is not an internet-facing service. Run only explicit, allowlisted handlers under minimal privileges. Treat submission metadata as data; never execute commands supplied in it. Keep the SQLite file and keys in access-controlled storage, and do not post credentials, request bodies, logs, database files, or customer data.

Report vulnerabilities using [GitHub private vulnerability reporting](https://github.com/Dmeight/offline-job-handoff-core/security/advisories/new) enabled for this repository. Include version, affected interface, observed impact, and sanitized reproduction details. Do not open a public issue for a security finding. No response SLA is promised.

CI uses GitHub-hosted runners, read-only repository access and no deployment secrets. Never attach a workstation with private data as a runner for public PRs. Maintain a clean release tree; use secret scanning and file-by-file provenance checks before publication.
