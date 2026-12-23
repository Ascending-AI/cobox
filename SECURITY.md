# Security Policy

Report security vulnerabilities privately through [GitHub private vulnerability reporting](https://github.com/Ascending-AI/cobox/security/advisories/new). Do not open a public issue or pull request for a security bug.

## Supported versions

Security fixes target `main` and the latest release.

## What to include

Include:

- The installed version (`cobox --version` or commit SHA).
- Operating system, kernel version, and `systemd --user` status.
- Minimal reproduction steps and the expected versus observed impact.

Never include live host secrets, credentials, kubeconfigs, or raw job logs.

## Response

Maintainers acknowledge private reports within 3 business days and coordinate disclosure and fixes through the GitHub security advisory before public release.

## Scope

cobox runs as a single-host development daemon for cooperating users and coding agents on a shared machine. It isolates deployments, ownership stamps, and resource admission on that host; it is not a multi-tenant sandbox for untrusted code. Vulnerabilities that cross ownership boundaries, bypass data protection, leak credentials, or cause unintended host command execution are in scope.
