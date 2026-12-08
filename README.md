# Offline reconciliation pilot

A small Python standard-library example for reconciling an uncertain message
outcome against a complete, trusted timeline. It is an offline contract and test
suite, not a deployed service or a production-ready delivery system.

## Run locally

Requires Python 3.10 or newer. From this directory (or the root of a standalone
copy of this directory):

```sh
python3 -B -m unittest discover -v
```

No installation, credentials, database, network access or paid service is needed.
All test identities, payloads, timestamps and responses are synthetic.

## Contract and behavior

`Intent` pins the complete payload, sender, destination, request namespace and
authority references into immutable hashes. The synthetic message ID uses UTF-8
percent encoding; the timeline schema and wire literals are illustrative and do
not establish compatibility with any installed transport.

`reconcile` loads an intent from an injected `ExternalAuthorityHost`, reads every
page through `ThreadReadHost` within a page budget, and checks the expected message
ID, full payload and metadata. A complete exact match is submitted to the
abstract authority's `record_transport` method. Only a matching authority receipt
produces `transport_accepted`.

Transport access is read-only. The authority receipt operation can write evidence
in a real implementation; this example provides no such implementation. The
reconciler never reserves a new intent, sends a message, permits a resend or calls
`acknowledge_applied_binding`. Recipient application and acknowledgement remain
separate, unimplemented responsibilities. `transport_accepted` is not proof that a
recipient applied anything.

Missing, conflicting, malformed, truncated or incomplete readback, exhausted page
budgets and host errors return `HOLD`. An ambiguous authority write also returns
`HOLD`, even if it may have committed. Retry reconciliation with the same intent
ID; absence never grants permission to resend.

Every item must explicitly carry `nextTextOffset: null` and
`textTruncated: false`. For this illustrative forward-read contract,
`earlierPosition` must be null on the initial page. On later pages its optional
integer value is backward-navigation metadata, not proof of completeness;
forward progress is checked through item positions and `nextPosition`.
Real adapters must validate their transport's pagination semantics separately.

## Limits

The tests use in-memory fixtures. Abstract base classes, typed objects, hashes and
fixture receipts do not authenticate a peer, caller, timeline or stored record.
A real integration would need independently trusted host adapters, authenticated
complete reads with defined concurrent-pagination and retention semantics,
durable transactional authority, restore protection, idempotent evidence recording
and separate recipient application verification. None is implemented or proven
here. No live acceptance, deployment approval, branch enforcement, signed
provenance or recipient acknowledgement is claimed.

## CI

The GitHub Actions workflow exposes the stable `pilot-checks` job on a standard
Linux hosted runner and runs only the standard-library tests. It uses read-only
repository permissions, a pinned checkout action and no secrets, deployments,
artifact uploads, external integrations or paid APIs. Standard hosted runners for
public repositories are eligible for free Actions usage under GitHub's current
terms. The workflow does not configure billing, repository rules or a signer.
