# Security policy

## Supported versions

Only the latest released version of moqqy receives security fixes.

## Reporting a problem

Please do not open a public issue for a security problem. Report it privately
through GitHub's [private vulnerability reporting](https://github.com/dineshadhi/moqqy/security/advisories/new)
for this repository, with the version, the backend (quinn or quiche), what you
found and, if you can, a way to reproduce it.

You should get a first reply within a week. Once a fix is ready, a release and
an advisory are published together, crediting you unless you ask otherwise.

## Scope

moqqy parses untrusted input from the network, so the most useful reports are
crashes, unbounded memory or CPU use, and parser bugs reachable by a peer.
Problems in quinn, quiche, rustls or BoringSSL themselves should go to those
projects.
