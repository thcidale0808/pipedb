# Security policy

## Supported versions

pipedb has no release yet. Fixes go to the `main` branch.

## Reporting a vulnerability

Please do not put the details of a vulnerability in a public issue.

[Open an issue](https://github.com/thcidale0808/pipedb/issues/new) that says
only that you have a security report and need a private way to send it. A
maintainer will arrange one.

## What pipedb does not protect against

The Server has no authentication and no TLS. It listens only on `127.0.0.1`,
and anyone who can connect from that machine can read every Table and insert
into it. Do not forward its port to a network you do not trust. These are
limits of the design, not vulnerabilities.
