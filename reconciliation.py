"""Offline reconciliation contract. No endpoint, sender or concrete authority.

Host adapters are trusted dependencies, not an authentication mechanism. Never load
them or their results from untrusted JSON. All wire values are a synthetic contract.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
import hashlib
import json
from urllib.parse import quote


class Hold(Exception):
    pass


def _sha(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _identity(value):
    return isinstance(value, str) and bool(value) and value == value.strip()


def _integer(value):
    return type(value) is int and value >= 0


def expected_message_id(namespace, client_request_id):
    """Synthetic stable message ID with UTF-8 percent encoding."""
    if not all(map(_identity, (namespace, client_request_id))):
        raise ValueError("namespace and clientRequestId required")
    return "message:rpc:{}:thread-send:{}".format(
        quote(namespace, safe="~()*!.'-"), quote(client_request_id, safe="~()*!.'-"))


@dataclass(frozen=True)
class Intent:
    intent_id: str
    workspace_id: str
    issue_id: str
    authority_decision_ref: str
    authority_event_ref: str
    environment_id: str
    namespace: str
    client_request_id: str
    sender_thread_id: str
    destination_thread_id: str
    payload: str
    expected_message_id: str = field(init=False)
    payload_sha256: str = field(init=False)
    identity_sha256: str = field(init=False)

    def __post_init__(self):
        if not all(_identity(getattr(self, k)) for k, f in self.__dataclass_fields__.items()
                   if f.init and k != "payload"):
            raise ValueError("complete immutable identity required")
        if not isinstance(self.payload, str) or not self.payload.strip():
            raise ValueError("full nonempty payload required")
        object.__setattr__(self, "expected_message_id",
                           expected_message_id(self.namespace, self.client_request_id))
        object.__setattr__(self, "payload_sha256", _sha(self.payload))
        # Explicit fields: init=False fields are not available until set.
        body = {k: getattr(self, k) for k in self.__dataclass_fields__ if k != "identity_sha256"}
        canonical = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        object.__setattr__(self, "identity_sha256", _sha(canonical))


@dataclass(frozen=True)
class StoredIntent:
    intent: Intent
    revision: int
    claim_ref: str


@dataclass(frozen=True)
class TransportEvidence:
    identity_sha256: str
    message_id: str
    item_id: str
    position: int
    pages_read: int


@dataclass(frozen=True)
class AuthorityReceipt:
    identity_sha256: str
    operation: str
    reference: str
    revision: int


class ExternalAuthorityHost(ABC):
    """Hosted transactional RPC contract, not a local persistence adapter.

    Host-selected identity is out-of-band; no worker bearer/claimed principal.
    Implementations must authenticate both peer and caller outside worker control.
    Typed objects alone are not authenticated evidence.
    """

    @abstractmethod
    def reserve_intent(self, intent: Intent, *, expected_control_revision: int,
                       idempotency_key: str) -> StoredIntent:
        """Atomically verify decision/event, pin all bytes, and reserve one claim.

        Immutable key/hash conflicts reject; exact retry returns original record.
        Ambiguous commit requires read_intent; never mint another send identity.
        """

    @abstractmethod
    def read_intent(self, intent_id: str) -> StoredIntent:
        """Strong authority read including original claim/revision; missing => HOLD."""

    @abstractmethod
    def record_transport(self, stored: StoredIntent,
                         evidence: TransportEvidence) -> AuthorityReceipt:
        """Atomic CAS/identical replay; only trusted host readback may call this."""

    @abstractmethod
    def acknowledge_applied_binding(self, intent_id: str, *, expected_revision: int,
                                    idempotency_key: str) -> AuthorityReceipt:
        """Separate recipient operation: derive recipient from authenticated host identity.

        Service re-reads binding, decision/event, claim, payload and transport record;
        verify applied binding before ACK. Reconciliation NEVER invokes this RPC.
        """


class ThreadReadHost(ABC):
    @abstractmethod
    def read_thread(self, *, environmentId: str, threadId: str, view: str,
                    afterPosition: int, limit: int, maxCharsPerItem: int) -> dict:
        """Authenticated complete timeline page from a pinned host.

        Host validates full transport schema/peer/environment. No worker JSON or tokens.
        Use a read scope without acknowledgement or other read side effects.
        No send API is exposed by this boundary.
        """


@dataclass(frozen=True)
class Reconciliation:
    status: str
    reason: str
    transport_receipt: AuthorityReceipt | None = None
    resend_allowed: bool = field(default=False, init=False)


def _read_evidence(intent, reader, max_pages):
    cursor, match = -1, None
    for page_number in range(1, max_pages + 1):
        page = reader.read_thread(environmentId=intent.environment_id,
                              threadId=intent.destination_thread_id, view="messages",
                              afterPosition=cursor, limit=100, maxCharsPerItem=20000)
        if (not isinstance(page, dict) or not isinstance(page.get("thread"), dict)
                or page["thread"].get("threadId") != intent.destination_thread_id):
            raise Hold("destination or readback schema conflict")
        items = page.get("items")
        if (type(page.get("hasMore")) is not bool or not isinstance(items, list)
                or "nextPosition" not in page
                or (page["nextPosition"] is not None and not _integer(page["nextPosition"]))
                or (page.get("earlierPosition") is not None
                    and not _integer(page["earlierPosition"]))
                or (cursor == -1 and ("earlierPosition" not in page
                                      or page["earlierPosition"] is not None))):
            raise Hold("incomplete pagination")
        for item in items:
            if (not isinstance(item, dict) or not _integer(item.get("position"))
                    or item["position"] <= cursor or not _identity(item.get("itemId"))
                    or "text" not in item or (item["text"] is not None
                                               and not isinstance(item["text"], str))):
                raise Hold("malformed timeline or pagination")
            cursor = item["position"]
            if ("nextTextOffset" not in item or item.get("textTruncated") is not False
                    or item["nextTextOffset"] is not None):
                raise Hold("truncated text")
            # A different ID for the same sender/body cannot satisfy this intent.
            same_body = (item.get("text") == intent.payload
                         and item.get("senderThreadId") == intent.sender_thread_id
                         and item.get("sourceThreadId") == intent.destination_thread_id)
            if item.get("messageId") != intent.expected_message_id:
                if same_body:
                    raise Hold("message ID conflict")
                continue
            expected = dict(sourceThreadId=intent.destination_thread_id,
                            senderThreadId=intent.sender_thread_id, text=intent.payload,
                            createdBy="agent", creationSource="rpc",
                            visibility="local", type="user_message")
            if match is not None or any(item.get(k) != v for k, v in expected.items()):
                raise Hold("message identity, body, sender or destination conflict")
            match = item
        if (page["nextPosition"] != (cursor if items else None)
                or (page["hasMore"] and not items)):
            raise Hold("incomplete pagination")
        if not page["hasMore"]:
            if match is None:
                raise Hold("read absence never authorizes resend")
            return TransportEvidence(intent.identity_sha256, intent.expected_message_id,
                                     match["itemId"], match["position"], page_number)
    raise Hold("pagination budget exhausted")


def reconcile(intent_id, authority, reader, *, max_pages=20):
    """Host-only entry: load identity from authority, then read transport; never send/ACK.

    An ambiguous authority write returns HOLD even if it may have committed.
    Caller may repeat this read/reconcile using the SAME intent ID, never resend.
    """
    try:
        if (not _identity(intent_id) or not isinstance(authority, ExternalAuthorityHost)
                or not isinstance(reader, ThreadReadHost) or not _integer(max_pages) or max_pages == 0):
            raise Hold("trusted host adapters and bounded read required")
        stored = authority.read_intent(intent_id)
        if (type(stored) is not StoredIntent or type(stored.intent) is not Intent
                or stored.intent.intent_id != intent_id or not _integer(stored.revision)
                or stored.revision == 0 or not _identity(stored.claim_ref)):
            raise Hold("authority intent or claim unavailable")
        evidence = _read_evidence(stored.intent, reader, max_pages)
        receipt = authority.record_transport(stored, evidence)
        if (type(receipt) is not AuthorityReceipt or receipt.operation != "transport_accepted"
                or receipt.identity_sha256 != stored.intent.identity_sha256
                or not _identity(receipt.reference) or not _integer(receipt.revision)
                or receipt.revision < stored.revision):
            raise Hold("authority transport receipt conflict")
        return Reconciliation("transport_accepted", "Recipient applied-binding ACK still required", receipt)
    except Hold as exc:
        return Reconciliation("HOLD", str(exc))
    except Exception:
        # Authentication, timeout, malformed response, CAS and commit ambiguity all HOLD.
        # Never include arbitrary host error text, which may contain credentials.
        return Reconciliation("HOLD", "host read or authority outcome unavailable")
