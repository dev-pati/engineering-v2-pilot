"""Synthetic, in-memory host fixtures only; no database or network."""
from copy import deepcopy
from dataclasses import FrozenInstanceError, asdict, replace
import hashlib
import unittest

from reconciliation import (
    AuthorityReceipt, ExternalAuthorityHost, Intent, StoredIntent, ThreadReadHost,
    expected_message_id, reconcile,
)


def intent(**changes):
    values = dict(intent_id="intent-1", workspace_id="workspace-1", issue_id="issue-1",
                  authority_decision_ref="decision-7", authority_event_ref="event-8",
                  environment_id="host-1", namespace="provider-session-1",
                  client_request_id="request-1", sender_thread_id="sender-thread",
                  destination_thread_id="recipient-thread", payload="exact\nfull payload 😀\n")
    return Intent(**(values | changes))


def item(i, **changes):
    # Synthetic timeline item keys consumed by the reconciliation contract.
    return dict(position=0, visibility="local", sourceThreadId=i.destination_thread_id,
                itemId="item-1", runId="run-1", messageId=i.expected_message_id,
                createdBy="agent", creationSource="rpc", senderThreadId=i.sender_thread_id,
                type="user_message", status="completed", title=None, text=i.payload,
                textTruncated=False, nextTextOffset=None,
                updatedAt="2000-01-01T00:00:00.000Z") | changes


def page(i, items, **changes):
    # Only consumed thread detail is shortened; a real host validates the FULL schema.
    return dict(thread=dict(threadId=i.destination_thread_id), recentRuns=[], items=items,
                nextPosition=items[-1]["position"] if items else None,
                hasMore=False, earlierPosition=None) | changes


class FixtureReader(ThreadReadHost):
    def __init__(self, *pages):
        self.pages, self.calls = list(pages), []

    def read_thread(self, **request):
        self.calls.append(request)
        result = self.pages.pop(0)
        if isinstance(result, Exception):
            raise result
        return deepcopy(result)


class FixtureAuthority(ExternalAuthorityHost):
    """In-memory fixture, not a host authentication or transactional implementation."""
    def __init__(self, i):
        self.stored = StoredIntent(i, 3, "claim-1")
        self.recorded = []
        self.ack_calls = 0

    def reserve_intent(self, *args, **kwargs):
        raise NotImplementedError("no external transaction exists in this fixture")

    def read_intent(self, intent_id):
        return self.stored

    def record_transport(self, stored, evidence):
        self.recorded.append((stored, evidence))
        return AuthorityReceipt(stored.intent.identity_sha256, "transport_accepted", "tx-4", 4)

    def acknowledge_applied_binding(self, *args, **kwargs):
        self.ack_calls += 1
        raise AssertionError("Recipient acknowledgement must never come from reconciliation")


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.i = intent()
        self.a = FixtureAuthority(self.i)

    def run_read(self, *pages, **kwargs):
        reader = FixtureReader(*pages)
        return reconcile(self.i.intent_id, self.a, reader, **kwargs), reader

    def assert_hold(self, result, *, records=0):
        self.assertEqual(result.status, "HOLD")
        self.assertFalse(result.resend_allowed)
        self.assertIsNone(result.transport_receipt)
        self.assertEqual(len(self.a.recorded), records)
        self.assertEqual(self.a.ack_calls, 0)

    def test_stable_id_uses_utf8_percent_encoding(self):
        self.assertEqual(expected_message_id("session:/ α", "req:/😀!'()*~"),
                         "message:rpc:session%3A%2F%20%CE%B1:thread-send:"
                         "req%3A%2F%F0%9F%98%80!'()*~")

    def test_new_namespace_changes_id_even_with_same_request(self):
        self.assertNotEqual(self.i.expected_message_id,
                            replace(self.i, namespace="session-2").expected_message_id)

    def test_immutable_complete_record_and_full_payload_digest(self):
        row = asdict(self.i)
        self.assertTrue({"namespace", "client_request_id", "expected_message_id",
                         "sender_thread_id", "destination_thread_id", "payload_sha256",
                         "authority_decision_ref", "authority_event_ref"} <= row.keys())
        self.assertEqual(row["payload_sha256"], hashlib.sha256(self.i.payload.encode()).hexdigest())
        self.assertNotEqual(self.i.payload_sha256,
                            replace(self.i, payload=self.i.payload.rstrip()).payload_sha256)
        with self.assertRaises(FrozenInstanceError):
            self.i.namespace = "different"
        for key in ("namespace", "client_request_id", "sender_thread_id", "destination_thread_id",
                    "authority_decision_ref", "authority_event_ref", "environment_id", "issue_id"):
            with self.subTest(key=key):
                self.assertNotEqual(self.i.identity_sha256,
                                    replace(self.i, **{key: "different"}).identity_sha256)

    def test_incomplete_intent_rejected(self):
        for key in ("namespace", "authority_decision_ref", "authority_event_ref", "payload"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                intent(**{key: ""})

    def test_exact_match_records_transport_only(self):
        result, reader = self.run_read(page(self.i, [item(self.i)]))
        self.assertEqual(result.status, "transport_accepted")
        self.assertIn("ACK still required", result.reason)
        self.assertFalse(result.resend_allowed)
        self.assertEqual(self.a.ack_calls, 0)
        stored, evidence = self.a.recorded[0]
        self.assertEqual(stored.intent, self.i)
        self.assertEqual(evidence.identity_sha256, self.i.identity_sha256)
        self.assertEqual(evidence.message_id, self.i.expected_message_id)
        self.assertEqual(reader.calls, [dict(environmentId="host-1", threadId="recipient-thread",
                                       view="messages", afterPosition=-1,
                                       limit=100, maxCharsPerItem=20000)])

    def test_match_on_later_page_and_all_pages_consumed(self):
        first = item(self.i, messageId="other", text="other")
        result, reader = self.run_read(page(self.i, [first], hasMore=True),
                                   page(self.i, [item(self.i, position=4)]))
        self.assertEqual(result.status, "transport_accepted")
        self.assertEqual([r["afterPosition"] for r in reader.calls], [-1, 0])
        self.assertEqual(self.a.recorded[0][1].pages_read, 2)

    def test_match_does_not_short_circuit_later_conflict(self):
        result, _ = self.run_read(page(self.i, [item(self.i)], hasMore=True),
                                  page(self.i, [item(self.i, position=1, senderThreadId="attacker")]))
        self.assert_hold(result)

    def test_all_identity_and_payload_conflicts_hold(self):
        for change in (dict(messageId="wrong"), dict(senderThreadId="wrong"),
                       dict(sourceThreadId="wrong"), dict(text=self.i.payload[:-1]),
                       dict(createdBy="user"), dict(creationSource="api"),
                       dict(visibility="inherited"), dict(type="assistant_message")):
            with self.subTest(change=change):
                result, _ = self.run_read(page(self.i, [item(self.i, **change)]))
                self.assert_hold(result)

    def test_duplicate_expected_id_holds(self):
        result, _ = self.run_read(page(self.i, [item(self.i), item(self.i, position=1)]))
        self.assert_hold(result)

    def test_destination_envelope_conflict_holds(self):
        result, _ = self.run_read(page(self.i, [item(self.i)], thread=dict(threadId="wrong")))
        self.assert_hold(result)

    def test_truncated_match_or_unrelated_text_holds(self):
        for entry in (item(self.i, textTruncated=True, nextTextOffset=3),
                      item(self.i, textTruncated=True, nextTextOffset=3,
                           messageId="other", text="other")):
            with self.subTest(entry=entry):
                result, _ = self.run_read(page(self.i, [entry]))
                self.assert_hold(result)

    def test_missing_text_offset_holds_for_match_and_unrelated_item(self):
        for changes in ({}, dict(messageId="other", text="other")):
            with self.subTest(changes=changes):
                entry = item(self.i, **changes)
                del entry["nextTextOffset"]
                result, _ = self.run_read(page(self.i, [entry]))
                self.assert_hold(result)

    def test_incomplete_pagination_holds_even_after_match(self):
        for change in (dict(nextPosition=None), dict(nextPosition=False), dict(hasMore="false"),
                       dict(earlierPosition=0), dict(hasMore=True)):
            with self.subTest(change=change):
                result, _ = self.run_read(page(self.i, [item(self.i)], **change), max_pages=1)
                self.assert_hold(result)

    def test_missing_earlier_position_and_empty_more_hold(self):
        p = page(self.i, [item(self.i)])
        del p["earlierPosition"]
        for p in (p, page(self.i, [], hasMore=True)):
            result, _ = self.run_read(p)
            self.assert_hold(result)

    def test_repeating_or_decreasing_position_holds(self):
        result, _ = self.run_read(page(self.i, [item(self.i)], hasMore=True),
                                  page(self.i, [item(self.i)]))
        self.assert_hold(result)

    def test_timeout_after_match_holds(self):
        result, _ = self.run_read(page(self.i, [item(self.i)], hasMore=True), TimeoutError())
        self.assert_hold(result)

    def test_complete_absence_never_authorizes_resend(self):
        for p in (page(self.i, []), page(self.i, [item(self.i, messageId="other", text="other")])):
            result, _ = self.run_read(p)
            self.assert_hold(result)
            self.assertIn("absence", result.reason)

    def test_untrusted_json_and_bearer_are_not_authentication(self):
        self.a.stored = asdict(self.a.stored) | {"authenticated": True, "bearer": "untrusted"}
        result, reader = self.run_read(page(self.i, [item(self.i)]))
        self.assert_hold(result)
        self.assertEqual(reader.calls, [])
        self.assert_hold(reconcile("intent-1", {"authenticated": True}, FixtureReader()))
        with self.assertRaises(TypeError):
            reconcile("intent-1", self.a, FixtureReader(), bearer="worker-token")

    def test_missing_claim_wrong_intent_and_invalid_revision_hold(self):
        original = self.a.stored
        for record in (None, replace(original, claim_ref=""), replace(original, revision=True),
                       replace(original, intent=replace(self.i, intent_id="different"))):
            self.a.stored = record
            result, reader = self.run_read(page(self.i, [item(self.i)]))
            self.assert_hold(result)
            self.assertEqual(reader.calls, [])

    def test_authority_read_timeout_holds_before_reader(self):
        def timeout(_):
            raise TimeoutError("sensitive-host-error")
        self.a.read_intent = timeout
        result, reader = self.run_read(page(self.i, [item(self.i)]))
        self.assert_hold(result)
        self.assertEqual(reader.calls, [])
        self.assertNotIn("sensitive", result.reason)

    def test_host_authentication_failure_holds_without_records(self):
        result, _ = self.run_read(PermissionError("untrusted peer or scope"))
        self.assert_hold(result)

    def test_malformed_timeline_and_worker_reader_json_hold(self):
        for entry in (item(self.i, position=True), item(self.i, text=None),
                      item(self.i, itemId=""), item(self.i, nextTextOffset=3)):
            with self.subTest(entry=entry):
                result, _ = self.run_read(page(self.i, [entry]))
                self.assert_hold(result)
        self.assert_hold(reconcile(self.i.intent_id, self.a, {"authenticated": True}))

    def test_ambiguous_authority_commit_holds_no_ack_or_send(self):
        original = self.a.record_transport
        def commit_then_timeout(stored, evidence):
            original(stored, evidence)
            raise TimeoutError()
        self.a.record_transport = commit_then_timeout
        result, _ = self.run_read(page(self.i, [item(self.i)]))
        self.assert_hold(result, records=1)

    def test_untrusted_or_conflicting_authority_receipt_holds(self):
        good = AuthorityReceipt(self.i.identity_sha256, "transport_accepted", "tx-4", 4)
        for receipt in (asdict(good), replace(good, identity_sha256="wrong"),
                        replace(good, operation="binding_applied"), replace(good, revision=2),
                        replace(good, reference="")):
            self.a.record_transport = lambda *args: receipt
            result, _ = self.run_read(page(self.i, [item(self.i)]))
            self.assert_hold(result)

    def test_no_send_surface_and_abstract_hosts_are_unconfigured(self):
        self.assertFalse(any("send" in name for name in ThreadReadHost.__dict__))
        for cls in (ThreadReadHost, ExternalAuthorityHost):
            with self.assertRaises(TypeError):
                cls()


if __name__ == "__main__":
    unittest.main()
