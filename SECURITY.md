# Security

- No secrets in this repository. All credentials come from a local
  `.env` file (see `.env.example`); never commit a real `.env`.
- Services bind to localhost only. Put remote access behind your own
  VPN or authenticated reverse proxy; never publish these ports.
- Database access is split by least-privilege identities:
  `airflow_user`, `pipeline_user`, `metabase_app`, `metabase_reader`.
  Do not run services as the Postgres superuser.
- Offsite backup uses a create-only cloud identity that can upload
  backup files but cannot list, download, or delete them.
- If you find a credential in this repo, treat it as compromised,
  rotate it, and report it privately to the maintainer.
