import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pylsqpack  # noqa: E402

from app.qpack_engine import Session  # noqa: E402
from app.scenarios import run_comparison, run_script  # noqa: E402


class EncoderHoldScenarioTest(unittest.TestCase):
    """Default guided script: encoder lane detained from the start."""

    def setUp(self):
        self.s = Session(cap=2, hold_encoder=True, hold_feedback=False)

    def test_mid_state_blocking_and_cap(self):
        self.s.run_until_idle()
        snap = self.s.snapshot()
        self.assertEqual(snap["status"], "settled")
        # A1 (self-contained literal), B1 (second group's first literal) and
        # M (static-only) decode first.
        self.assertEqual(snap["decode_order_ids"], ["A1", "B1", "M"])
        # A2/A3 reference group-A entries whose encoder bytes are detained.
        self.assertEqual(snap["receiver_blocked_sids"], [3, 5])
        self.assertEqual(
            {sid: self.s.streams[sid].phase for sid in (3, 5)},
            {3: "blocked", 5: "blocked"},
        )
        # A4 would be the third group-A dynamic stream -> controller parks it;
        # the whole group B repeat set stays behind it in the cap queue too.
        self.assertEqual(snap["cap_deferred_ids"], ["A4", "B2", "B3"])
        self.assertEqual(snap["potential_blocked"], 2)
        self.assertLessEqual(snap["max_potential"], 2)
        # The detained encoder lane holds settings + A2 table update.
        self.assertGreaterEqual(snap["gates"]["encoder"]["queue_bytes"], 550)
        # No acks have reached the encoder controller yet.
        self.assertEqual(snap["acked_sids"], [])

    def test_release_encoder_then_continuation(self):
        self.s.run_until_idle()
        snap = self.s.set_gate("encoder", False)
        # Pumping the encoder lane resumes A2/A3; their acks flow on the open
        # feedback lane and are registered immediately.
        self.assertEqual(snap["decode_order_ids"], ["A1", "B1", "M", "A2", "A3"])
        self.assertEqual(snap["potential_blocked"], 0)
        self.assertEqual(set(snap["acked_sids"]), {3, 5})
        for sid in (1, 11, 17, 3, 5):
            self.assertTrue(self.s.streams[sid].verified)

        self.s.run_until_idle()
        snap = self.s.snapshot()
        self.assertEqual(snap["status"], "done")
        self.assertEqual(
            snap["decode_order_ids"], ["A1", "B1", "M", "A2", "A3", "A4", "B2", "B3"]
        )
        self.assertTrue(snap["all_verified"])
        self.assertEqual(snap["potential_blocked"], 0)
        # Fixed batch footprint measured from the real pylsqpack output.
        st = snap["stats"]
        # Group A: 559B literal block + three 12B reference blocks; group B:
        # 334B literal block + two 9B reference blocks; manifest 10B.
        self.assertEqual(st["header_block_bytes"], 559 + 12 * 3 + 334 + 9 * 2 + 10)
        self.assertEqual(st["table_update_bytes"], 548 + 326)
        self.assertEqual(st["settings_bytes"], 3)
        self.assertEqual(st["feedback_bytes"], 5)
        # Per-stream byte split matches the real pylsqpack strategy.
        by_id = {s["sample_id"]: s for s in snap["streams"]}
        self.assertEqual(
            (by_id["A1"]["block_bytes"], by_id["A1"]["enc_update_bytes"]), (559, 0)
        )
        self.assertEqual(by_id["A1"]["uses_dynamic"], False)
        self.assertEqual(
            (by_id["A2"]["block_bytes"], by_id["A2"]["enc_update_bytes"]), (12, 548)
        )
        self.assertEqual(
            (by_id["A3"]["block_bytes"], by_id["A3"]["enc_update_bytes"]), (12, 0)
        )
        self.assertEqual(
            (by_id["A4"]["block_bytes"], by_id["A4"]["enc_update_bytes"]), (12, 0)
        )
        self.assertEqual(
            (by_id["B1"]["block_bytes"], by_id["B1"]["enc_update_bytes"]), (334, 0)
        )
        self.assertEqual(by_id["B1"]["uses_dynamic"], False)
        self.assertEqual(
            (by_id["B2"]["block_bytes"], by_id["B2"]["enc_update_bytes"]), (9, 326)
        )
        self.assertEqual(
            (by_id["B3"]["block_bytes"], by_id["B3"]["enc_update_bytes"]), (9, 0)
        )
        self.assertEqual(
            (by_id["M"]["block_bytes"], by_id["M"]["enc_update_bytes"]), (10, 0)
        )


class FeedbackHoldScenarioTest(unittest.TestCase):
    def test_feedback_hold_stales_ack_accounting(self):
        s = Session(cap=2, hold_encoder=False, hold_feedback=True)
        s.run_until_idle()
        snap = s.snapshot()
        # Receiver decoded the literal blocks plus two budget-sized repeats...
        self.assertEqual(snap["decode_order_ids"], ["A1", "A2", "A3", "B1", "M"])
        self.assertEqual(snap["receiver_blocked_sids"], [])
        # ...but the two Section Acks are detained, so the encoder controller
        # still counts two potential blocked streams and parks A4.
        self.assertEqual(snap["potential_blocked"], 2)
        self.assertEqual(snap["gates"]["feedback"]["queue_bytes"], 2)
        self.assertEqual(snap["cap_deferred_ids"], ["A4", "B2", "B3"])
        self.assertTrue(s.streams[3].verified and s.streams[5].verified)

        snap = s.set_gate("feedback", False)
        self.assertEqual(snap["potential_blocked"], 0)
        self.assertEqual(set(snap["acked_sids"]), {3, 5})
        s.run_until_idle()
        snap = s.snapshot()
        self.assertEqual(snap["status"], "done")
        self.assertEqual(len(snap["decode_order_ids"]), 8)
        self.assertTrue(snap["all_verified"])


class CapZeroTest(unittest.TestCase):
    def test_cap_zero_uses_self_contained_blocks(self):
        result = run_script(0, "encoder_hold")
        row = result["final"]
        self.assertTrue(row["all_verified"])
        self.assertEqual(row["receiver_blocked_ids"], [])
        self.assertEqual(row["cap_deferred_ids"], [])
        self.assertEqual(row["max_potential"], 0)
        # Every download block is the self-contained literal form; no 12B refs.
        blocks = {s["id"]: s["block_bytes"] for s in row["stream_bytes"]}
        self.assertEqual(blocks["A1"], blocks["A2"])
        self.assertEqual(blocks["A2"], blocks["A3"])
        self.assertEqual(blocks["A3"], blocks["A4"])
        self.assertEqual(blocks["B1"], blocks["B2"])
        self.assertEqual(blocks["B2"], blocks["B3"])
        self.assertEqual(blocks["M"], 10)
        for sid, b in blocks.items():
            if sid != "M":
                self.assertGreater(b, 100)


class ComparisonMatrixTest(unittest.TestCase):
    def test_all_caps_and_scripts_complete_verified_within_cap(self):
        rows = run_comparison([0, 1, 2, 3, 4], "both")
        self.assertEqual(len(rows), 10)
        for row in rows:
            self.assertTrue(row["all_verified"], f"cap={row['cap']} script={row['script']}")
            self.assertEqual(len(row["decode_order_ids"]), 8)
            self.assertEqual(
                sorted(row["decode_order_ids"]),
                ["A1", "A2", "A3", "A4", "B1", "B2", "B3", "M"],
            )
            self.assertLessEqual(row["max_potential"], max(row["cap"], 0))
            if row["cap"] > 0:
                # Once the connection drains, the same batch converges to the
                # same real byte footprint regardless of the cap.
                footprints = {r["qpack_total_bytes"] for r in rows if r["cap"] > 0}
                self.assertEqual(len(footprints), 1)

    def test_cap_shapes_mid_blocking(self):
        enc_rows = {r["cap"]: r for r in run_comparison([1, 2, 3, 4], "encoder_hold")}
        self.assertEqual(enc_rows[1]["receiver_blocked_ids"], ["A2"])
        self.assertEqual(enc_rows[1]["cap_deferred_ids"], ["A3", "A4", "B2", "B3"])
        self.assertEqual(enc_rows[2]["receiver_blocked_ids"], ["A2", "A3"])
        self.assertEqual(enc_rows[2]["cap_deferred_ids"], ["A4", "B2", "B3"])
        # cap 4 admits both groups' first repeats: A2/A3/A4 and B2 block.
        self.assertEqual(enc_rows[4]["receiver_blocked_ids"], ["A2", "A3", "A4", "B2"])
        self.assertEqual(enc_rows[4]["cap_deferred_ids"], ["B3"])


class PrefixSendTest(unittest.TestCase):
    """On-demand prefix delivery while the encoder gate stays detained."""

    def _settled(self, cap=4):
        # cap 4 lets both groups' first repeats reach the receiver:
        # A2/A3/A4 and B2 are blocked on two independent insert batches that
        # sit back-to-back in the same pending encoder block.
        s = Session(cap=cap, hold_encoder=True, hold_feedback=False)
        s.run_until_idle()
        snap = s.snapshot()
        self.assertEqual(snap["receiver_blocked_sids"], [3, 5, 7, 13])
        self.assertEqual(snap["cap_deferred_ids"], ["B3"])
        queued = s.snapshot()["gates"]["encoder"]["queue_bytes"]
        self.assertGreater(queued, 0)
        return s

    def test_pending_block_holds_both_groups(self):
        s = self._settled()
        view = s._pending_encoder_view()
        origins = [seg["origin_sid"] for seg in view["segments"] if seg["origin_sid"]]
        # Group A update (sid 3) and group B update (sid 13) in one pending block.
        self.assertIn(3, origins)
        self.assertIn(13, origins)
        self.assertGreaterEqual(len(view["insert_boundaries"]), 2)

    def test_prefix_unblocks_requested_group_and_keeps_gate_held(self):
        s = self._settled()
        pending_before = s.snapshot()["gates"]["encoder"]["queue_bytes"]
        result = s.send_prefix_for_stream(3)["prefix_result"]
        self.assertTrue(result["sent"])
        self.assertFalse(result["reselect"])
        # Shortest prefix is strictly shorter than the whole pending block:
        # group B's inserts must stay queued.
        self.assertLess(result["fed_bytes"], pending_before)
        self.assertGreater(result["remaining_bytes"], 0)
        self.assertEqual(result["remaining_bytes"], s.snapshot()["gates"]["encoder"]["queue_bytes"])
        # All streams whose dependencies the prefix satisfies resume together.
        self.assertEqual(set(result["resumed_ids"]), {"A2", "A3", "A4"})
        for sid in (3, 5, 7):
            self.assertEqual(s.streams[sid].phase, "decoded")
            self.assertTrue(s.streams[sid].verified)
        # B2 still blocked; the gate is still held.
        self.assertEqual(s.streams[13].phase, "blocked")
        self.assertTrue(s.enc_gate_held)
        # Exactly one feed_encoder call per touched chunk (TSU + A2 update).
        self.assertEqual(result["decoder_calls"], 2)

    def test_second_prefix_continues_without_resending(self):
        s = self._settled()
        first = s.send_prefix_for_stream(3)["prefix_result"]
        produced = sum(len(c.data) for c in s.chunks if c.channel == "encoder")
        # The second prefix starts at the offset the first one stopped at.
        second = s.send_prefix_for_stream(13)["prefix_result"]
        self.assertTrue(second["sent"])
        self.assertEqual(set(second["resumed_ids"]), {"B2"})
        self.assertEqual(second["remaining_bytes"], 0)
        # Releasing the gate afterwards must not re-send any delivered byte.
        s.set_gate("encoder", False)
        s.run_until_idle()
        snap = s.snapshot()
        self.assertTrue(snap["all_verified"])
        self.assertEqual(snap["stats"]["encoder_delivered_bytes"], produced)
        self.assertEqual(
            snap["prefix_summary"]["fed_bytes"],
            first["fed_bytes"] + second["fed_bytes"],
        )
        # The two prefixes together account for every encoder byte exactly once.
        self.assertEqual(snap["prefix_summary"]["fed_bytes"], produced)

    def test_reselect_when_stream_not_blocked_sends_nothing(self):
        s = self._settled()
        # A1 already decoded -> reselect, zero bytes.
        result = s.send_prefix_for_stream(1)["prefix_result"]
        self.assertTrue(result["reselect"])
        self.assertFalse(result["sent"])
        self.assertEqual(result["fed_bytes"], 0)
        self.assertEqual(result["decoder_calls"], 0)
        self.assertEqual(s.prefix_bytes_total, 0)
        # Unknown stream id is also a no-op reselect.
        result = s.send_prefix_for_stream(999)["prefix_result"]
        self.assertTrue(result["reselect"])
        self.assertEqual(result["fed_bytes"], 0)
        # After a successful prefix the resumed stream cannot be re-requested.
        s.send_prefix_for_stream(3)
        again = s.send_prefix_for_stream(3)["prefix_result"]
        self.assertTrue(again["reselect"])
        self.assertEqual(again["fed_bytes"], 0)

    def test_held_feedback_keeps_budget_after_prefix_resume(self):
        s = Session(cap=2, hold_encoder=True, hold_feedback=True)
        s.run_until_idle()
        self.assertEqual(s.potential_blocked, 2)
        result = s.send_prefix_for_stream(3)["prefix_result"]
        self.assertTrue(result["sent"])
        self.assertEqual(set(result["resumed_ids"]), {"A2", "A3"})
        # Feedback is detained: acks never reach the controller, so the cap
        # budget must not be released early.
        self.assertEqual(s.potential_blocked, 2)
        self.assertEqual(s.acked_sids, set())
        self.assertTrue(s.fb_gate_held)
        # Parked streams stay parked even after more scheduling attempts.
        s.run_until_idle()
        self.assertEqual(
            sorted(rt.sample.id for rt in s.streams.values() if rt.phase == "wait_cap"),
            ["A4", "B2", "B3"],
        )
        # Releasing feedback frees the budget and the batch can then finish.
        s.set_gate("feedback", False)
        s.run_until_idle()
        s.set_gate("encoder", False)
        s.run_until_idle()
        self.assertTrue(s.snapshot()["all_verified"])

    def test_prefix_requires_held_gate(self):
        # With an open encoder lane there is nothing detained: prefix requests
        # are rejected as no-op reselects.
        s = Session(cap=2, hold_encoder=False, hold_feedback=False)
        s.run_until_idle()
        result = s.send_prefix_for_stream(3)["prefix_result"]
        self.assertTrue(result["reselect"])
        self.assertFalse(result["sent"])

    def test_prefix_after_mid_instruction_suffix_still_reassembles(self):
        # Simulate an earlier partial delivery that stopped inside an
        # instruction: the queued chunk is now a suffix without parse
        # alignment.  The next on-demand send must still resume correctly and
        # the later gate release must not duplicate any byte.
        s = self._settled()
        tsu = s.enc_queue[0]
        a2 = s.enc_queue[1]
        s._deliver_encoder_bytes(tsu, tsu.data, reason="测试")
        s.enc_queue.remove(tsu)
        s._deliver_encoder_bytes(a2, a2.data[:100], reason="测试")
        self.assertGreater(a2.remaining_bytes, 0)
        result = s.send_prefix_for_stream(3)["prefix_result"]
        self.assertTrue(result["sent"])
        self.assertIn("A2", result["resumed_ids"])
        s.set_gate("encoder", False)
        s.run_until_idle()
        snap = s.snapshot()
        self.assertTrue(snap["all_verified"])
        produced = sum(len(c.data) for c in s.chunks if c.channel == "encoder")
        self.assertEqual(snap["stats"]["encoder_delivered_bytes"], produced)

    def test_oracle_agrees_with_real_decoder(self):
        # The throwaway oracle's measured prefix must match what the real
        # session decoder actually needs (no overshoot, no shortfall).
        s = self._settled()
        view = s._pending_encoder_view()
        cut = s._oracle_minimal_prefix(3, view["data"])
        # Replay independently on another fresh decoder.
        scout = pylsqpack.Decoder(s.table_capacity, max(s.cap, 1))
        for ch in s.chunks:
            if ch.channel == "encoder" and ch.sent_bytes:
                scout.feed_encoder(ch.data[: ch.sent_bytes])
        for sid in s.order:
            rt = s.streams[sid]
            if rt.send_order is not None and rt.block:
                try:
                    scout.feed_header(sid, rt.block)
                except pylsqpack.StreamBlocked:
                    pass
        scout.feed_encoder(view["data"][:cut])
        scout.resume_header(3)  # must not raise
        # One byte less (if it lands on a different boundary) cannot suffice.
        if cut > 1:
            scout2 = pylsqpack.Decoder(s.table_capacity, max(s.cap, 1))
            for ch in s.chunks:
                if ch.channel == "encoder" and ch.sent_bytes:
                    scout2.feed_encoder(ch.data[: ch.sent_bytes])
            for sid in s.order:
                rt = s.streams[sid]
                if rt.send_order is not None and rt.block:
                    try:
                        scout2.feed_header(sid, rt.block)
                    except pylsqpack.StreamBlocked:
                        pass
            scout2.feed_encoder(view["data"][: cut - 1])
            with self.assertRaises(pylsqpack.StreamBlocked):
                scout2.resume_header(3)


class InvariantTest(unittest.TestCase):
    def test_cap_invariant_under_arbitrary_gate_toggles(self):
        # Both lanes detained; interleave scheduling with an on-demand prefix
        # send.  The controller's potential count must never exceed the cap,
        # and releasing both lanes at the end finishes the whole batch.
        s = Session(cap=2, hold_encoder=True, hold_feedback=True)
        for _ in range(3):
            s.step()
            self.assertLessEqual(s.potential_blocked, 2)
        s.run_until_idle()
        self.assertLessEqual(s.potential_blocked, 2)
        blocked_sid = next(sid for sid, rt in s.streams.items() if rt.phase == "blocked")
        s.send_prefix_for_stream(blocked_sid)
        # Feedback is still detained, so the prefix resume must not free budget.
        self.assertLessEqual(s.potential_blocked, 2)
        self.assertEqual(s.potential_blocked, 2)
        s.set_gate("feedback", False)
        self.assertLessEqual(s.potential_blocked, 2)
        s.set_gate("encoder", False)
        s.run_until_idle()
        self.assertTrue(s.snapshot()["all_verified"])


if __name__ == "__main__":
    unittest.main()
