import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fastapi.testclient import TestClient  # noqa: E402

from app.main import app  # noqa: E402
from app.samples import MANIFEST_BODY  # noqa: E402


class ApiTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(app)

    def test_health_and_samples(self):
        r = self.client.get("/api/health")
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json()["ok"])
        self.assertIn("pylsqpack", r.json()["codec"])

        r = self.client.get("/api/samples")
        self.assertEqual(r.status_code, 200)
        data = r.json()
        self.assertEqual(
            [s["id"] for s in data["samples"]],
            ["A1", "A2", "A3", "A4", "B1", "B2", "B3", "M"],
        )
        groups = {s["id"]: s["group"] for s in data["samples"]}
        self.assertEqual(groups["A1"], groups["A4"])
        self.assertEqual(groups["B1"], groups["B3"])
        self.assertNotEqual(groups["A1"], groups["B1"])

    def test_manifest_matches_content_length(self):
        r = self.client.get("/api/manifest")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.headers["content-type"].split(";")[0], "application/json")
        self.assertEqual(int(r.headers["content-length"]), len(MANIFEST_BODY))
        self.assertEqual(r.json()["artifacts"][0]["size"], 184320)

    def test_index_and_static(self):
        r = self.client.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertIn("QPACK", r.text)
        r = self.client.get("/static/app.js")
        self.assertEqual(r.status_code, 200)
        self.assertIn("guidedDemo", r.text)
        r = self.client.get("/static/styles.css")
        self.assertEqual(r.status_code, 200)

    def test_full_interactive_flow_over_http(self):
        r = self.client.post("/api/sessions", json={"cap": 2, "hold_encoder": True, "hold_feedback": False})
        self.assertEqual(r.status_code, 200, r.text)
        s = r.json()
        sid = s["id"]
        self.assertTrue(s["gates"]["encoder"]["held"])

        # First step sends A1 (self-contained literal) and decodes immediately.
        r = self.client.post(f"/api/sessions/{sid}/step")
        self.assertEqual(r.status_code, 200, r.text)
        s = r.json()
        self.assertEqual(s["decode_order_ids"], ["A1"])
        self.assertEqual(s["streams"][0]["phase"], "decoded")

        # Run to the settled mid-state (A2/A3 blocked, A4+B group capped).
        r = self.client.post(f"/api/sessions/{sid}/run")
        self.assertEqual(r.status_code, 200, r.text)
        s = r.json()
        self.assertEqual(s["status"], "settled")
        self.assertEqual(s["decode_order_ids"], ["A1", "B1", "M"])
        self.assertEqual(s["receiver_blocked_sids"], [3, 5])
        self.assertEqual(s["cap_deferred_ids"], ["A4", "B2", "B3"])

        # Release encoder lane through the gate endpoint.
        r = self.client.post(f"/api/sessions/{sid}/gate", json={"channel": "encoder", "held": False})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["decode_order_ids"], ["A1", "B1", "M", "A2", "A3"])

        # Drain the rest.
        r = self.client.post(f"/api/sessions/{sid}/run")
        self.assertEqual(r.status_code, 200, r.text)
        s = r.json()
        self.assertEqual(s["status"], "done")
        self.assertEqual(len(s["decode_order_ids"]), 8)
        self.assertTrue(s["all_verified"])

        r = self.client.get(f"/api/sessions/{sid}")
        self.assertEqual(r.status_code, 200)

    def test_prefix_endpoint_hold_gate_and_resume(self):
        # cap 4: both groups' first repeats block behind one pending block.
        r = self.client.post("/api/sessions", json={"cap": 4, "hold_encoder": True, "hold_feedback": False})
        sid = r.json()["id"]
        self.client.post(f"/api/sessions/{sid}/run")

        # Reselect: A1 is already decoded -> no bytes sent.
        r = self.client.post(f"/api/sessions/{sid}/prefix", json={"stream_id": 1})
        self.assertEqual(r.status_code, 200, r.text)
        pr = r.json()["prefix_result"]
        self.assertTrue(pr["reselect"])
        self.assertFalse(pr["sent"])
        self.assertEqual(pr["fed_bytes"], 0)

        # Unknown stream is a no-op too (not a 404: operator is told to reselect).
        r = self.client.post(f"/api/sessions/{sid}/prefix", json={"stream_id": 4242})
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json()["prefix_result"]["reselect"])

        pending = self.client.get(f"/api/sessions/{sid}").json()["gates"]["encoder"]["queue_bytes"]

        # Prefix for A2 (sid 3): group A resumes, group B stays blocked.
        r = self.client.post(f"/api/sessions/{sid}/prefix", json={"stream_id": 3})
        self.assertEqual(r.status_code, 200, r.text)
        body = r.json()
        pr = body["prefix_result"]
        self.assertTrue(pr["sent"])
        self.assertLess(pr["fed_bytes"], pending)
        self.assertGreater(pr["remaining_bytes"], 0)
        self.assertEqual(set(pr["resumed_ids"]), {"A2", "A3", "A4"})
        self.assertTrue(body["session"]["gates"]["encoder"]["held"])
        phases = {st["sample_id"]: st["phase"] for st in body["session"]["streams"]}
        self.assertEqual(phases["B2"], "blocked")
        self.assertEqual(phases["A2"], "decoded")

        # Prefix for B2 (sid 13) drains the remainder; then the gate release
        # must not re-send anything and the round finishes.
        r = self.client.post(f"/api/sessions/{sid}/prefix", json={"stream_id": 13})
        pr = r.json()["prefix_result"]
        self.assertTrue(pr["sent"])
        self.assertEqual(pr["remaining_bytes"], 0)
        produced = sum(c["bytes"] for c in r.json()["session"]["chunks"] if c["channel"] == "encoder")
        self.client.post(f"/api/sessions/{sid}/gate", json={"channel": "encoder", "held": False})
        s = self.client.post(f"/api/sessions/{sid}/run").json()
        self.assertTrue(s["all_verified"])
        self.assertEqual(s["stats"]["encoder_delivered_bytes"], produced)
        self.assertEqual(s["prefix_summary"]["fed_bytes"], produced)
        self.assertGreaterEqual(s["prefix_summary"]["decoder_feed_calls"], 3)

    def test_prefix_with_held_feedback_does_not_release_budget(self):
        r = self.client.post("/api/sessions", json={"cap": 2, "hold_encoder": True, "hold_feedback": True})
        sid = r.json()["id"]
        self.client.post(f"/api/sessions/{sid}/run")
        r = self.client.post(f"/api/sessions/{sid}/prefix", json={"stream_id": 3})
        body = r.json()
        self.assertTrue(body["prefix_result"]["sent"])
        # Feedback gate still held -> potential stays at cap.
        self.assertEqual(body["session"]["potential_blocked"], 2)
        self.assertTrue(body["session"]["gates"]["feedback"]["held"])
        self.assertEqual(body["session"]["acked_sids"], [])

    def test_gate_feedback_flow(self):
        r = self.client.post("/api/sessions", json={"cap": 2, "hold_encoder": False, "hold_feedback": True})
        sid = r.json()["id"]
        r = self.client.post(f"/api/sessions/{sid}/run")
        s = r.json()
        self.assertEqual(s["cap_deferred_ids"], ["A4", "B2", "B3"])
        self.assertEqual(s["gates"]["feedback"]["queue_bytes"], 2)
        r = self.client.post(f"/api/sessions/{sid}/gate", json={"channel": "feedback", "held": False})
        self.assertEqual(r.json()["potential_blocked"], 0)
        r = self.client.post(f"/api/sessions/{sid}/run")
        self.assertTrue(r.json()["all_verified"])

    def test_compare_endpoint(self):
        r = self.client.get("/api/compare?caps=0,1,2&script=encoder_hold")
        self.assertEqual(r.status_code, 200, r.text)
        rows = r.json()["rows"]
        self.assertEqual([row["cap"] for row in rows], [0, 1, 2])
        for row in rows:
            self.assertTrue(row["all_verified"])

        r = self.client.get("/api/compare?caps=99")
        self.assertEqual(r.status_code, 400)

    def test_unknown_session_404(self):
        self.assertEqual(self.client.get("/api/sessions/nope").status_code, 404)
        self.assertEqual(
            self.client.post("/api/sessions/nope/step").status_code, 404
        )
        self.assertEqual(
            self.client.post("/api/sessions/nope/prefix", json={"stream_id": 3}).status_code,
            404,
        )


if __name__ == "__main__":
    unittest.main()
