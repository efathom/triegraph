# Security Policy

## Reporting a Vulnerability

We take security issues seriously. If you believe you have found a security vulnerability in Triegraph, please report it privately rather than opening a public issue.

**Do not** open a GitHub issue or PR with the details. Instead, report it privately via one of:

- **GitHub**: use the repository's *Private vulnerability reporting* feature (Security → Report a vulnerability), or
- **Email**: `security@efathom.com`

Please include:

- A clear description of the vulnerability and its impact
- Steps to reproduce, or a proof-of-concept if available
- The affected version(s) / commit(s)
- Any suggested remediation

## What to expect

- You will receive an acknowledgment within a few business days.
- We will validate the report and keep you informed of our assessment and fix timeline.
- Once a fix is available we will publish a security advisory and credit the reporter (unless you prefer to remain anonymous).

## Supported versions

| Version | Supported |
|---------|-----------|
| latest `main` | :white_check_mark: |

There are no tagged releases yet.

## Current security posture

Triegraph has **no authentication or encryption yet**. mTLS, RBAC and audit logging are planned, but not built. Until then:

- Run every port on a trusted, private network: Bolt (`--bolt`), the cluster's gRPC addresses (`addr` in the node and PD configs), and the admin HTTP address (`--http`).
- Bolt accepts any username and password; don't expose it to untrusted clients.
- The admin HTTP address binds to loopback by default. Widen it only behind a firewall, and leave `--pprof` off unless you need it.
- `--force-retire-store` permanently refuses a store id. Restrict who can run `triegraphd` against your PD.

Reports about the missing authentication itself are known; reports of anything that breaks the guarantees Triegraph does make are welcome. That includes data loss, wrong query results, or one node corrupting another's data.
