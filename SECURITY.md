# Security policy

## Supported versions

pipedb has no release yet. Fixes go to the `main` branch.

## Reporting a vulnerability

Please do not put the details of a vulnerability in a public issue.

[Open an issue](https://github.com/thcidale0808/pipedb/issues/new) that says
only that you have a security report and need a private way to send it. A
maintainer will arrange one.

## What pipedb does not protect against

For Postgres clients, the Server has no authentication and no TLS. It listens
only on `127.0.0.1`, so any program or user on the same machine can connect, under any user name.
Whoever connects can:

- list every Table and its columns, and read every row;
- create Tables and insert rows, which stay: the SQL has no `DELETE` or `DROP`;
- use up disk space, memory and CPU time, and take all 100 connections, so that
  others cannot connect;
- see file paths of the data directory in some error messages.

Do not forward or proxy its port to a network or a user you do not trust. These
are limits of the design, not vulnerabilities.

The [HTTP API](docs/ingestion.md#security) for ingestion is off by default. Every
request to it needs a token, and can only add a record to a configured target. It
has no TLS, so on a network the token and the records can be read on the way
unless a proxy adds it. Whoever has the token can fill the disk.
