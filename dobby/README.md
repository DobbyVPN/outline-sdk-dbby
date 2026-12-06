# Dobby Outline SDK

Public source: https://github.com/DobbyVPN/outline-sdk-dbby

This repository retains upstream's Apache-2.0 source and vanity Go module paths.
It carries the Dobby GOST Kuznyechik-MGM Shadowsocks implementation and the
HTTP/3 compatibility changes required by our consumers. Existing forks/tags and
application pins remain available; creating this repository does not update an
application or deployed VPN server.

## Modules and releases

Root and `x/` are separately versioned Go modules. `dobby/upstream.json` records
each accepted upstream stable tag/full commit and Dobby module tag. Dobby tags
use `vA.B.C-dbby.N` and `x/vA.B.C-dbby.N`. Module paths remain
`golang.getoutline.org/sdk` and `golang.getoutline.org/sdk/x`; consumers select
the Dobby implementation using exact versioned Go replacements.

Root is tested and released first. Only then does a separate tested x update
pin that released root. There is no local replace or Go workspace. The initial
root release therefore precedes the initial x release.

## Automatic stable updates

The upstream workflow runs daily at 06:17 UTC and can be dispatched on main.
It selects published, non-draft, non-prerelease numeric stable tags independently
for root and x; development heads and Dobby tags are excluded. If both advance, root goes first.
An x release cannot import unreleased root files from the same upstream tree.
The selected module's upstream diff is applied with three-way conflict checks,
preserving our code and independently owned CI/maintenance files.

Candidates go to an automation branch. A read-only validation job builds/tests
both modules with the race detector, upstream network tests/benchmarks, static
analysis, notices-compatible licenses and the retained cipher contract. Only
passing candidates can fast-forward main, satisfy its required status and gain
immutable module tags/releases. Main advancing during checks, a moved upstream
tag, merge conflicts or any failed check stops acceptance/publication.

Validation and publication are explicit jobs in the same workflow. Root
publication explicitly dispatches the x stage; it does not depend on a push
event from `GITHUB_TOKEN`, which GitHub suppresses. No long-lived account token
is stored in the repository. Test jobs have read-only permissions. Publication
is restricted to canonical main, and never deploys applications or servers.

Main must require the `SDK verification` status, including for administrators,
and reject force pushes/deletion. Tested updates fast-forward main directly;
a separate human PR approval is not required for the authorized automatic flow.
CI uses native CLI checks without Android emulators, VM lifecycle commands or
GUI applications. Historical upstream CI remains in Git history.

## Local checks

Run the commands in upstream AGENTS.md, plus:

```sh
python3 -m unittest discover -s dobby/tests -v
go test -race ./dobby/contract
actionlint .github/workflows/test.yml .github/workflows/upstream.yml
```

The GOST dependency is BSD-2-Clause; retain the upstream license/notice files.
BSD-2-Clause is explicitly included in the permissive-license check.
