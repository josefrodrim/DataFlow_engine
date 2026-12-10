# Security policy

## Supported versions

Only the latest release receives security fixes while the project is pre-1.0.

## Reporting a vulnerability

Do **not** open a public issue for security problems. Report them privately through
GitHub's [private vulnerability reporting](https://github.com/josefrodrim/DataFlow_engine/security/advisories/new).
Include the affected version, reproduction steps and the impact. You can expect an
acknowledgement within 7 days.

## Security-relevant design

- The REST API confines every file path to the configured workspace (`Workspace.resolve`),
  which blocks `..` traversal, absolute paths outside the workspace and symlink escapes.
- API SQL queries run in DuckDB with `enable_external_access = false` and a locked
  configuration. Tables are preloaded through the workspace-checked readers.
- Pipelines started through the API cannot read environment variables (`${env.*}`
  is disabled).
- YAML is parsed with `yaml.safe_load`; no code is executed from configuration.
- **The API has no authentication or rate limiting.** It binds to `127.0.0.1` by
  default. Expose it only behind an authenticating reverse proxy.
- Filter and derive expressions in pipelines are SQL that runs with the privileges of
  the process. The CLI trusts the pipeline files it runs, so only run pipelines from
  sources you trust.
