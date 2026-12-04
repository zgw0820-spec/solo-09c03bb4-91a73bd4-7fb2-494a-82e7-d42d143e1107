"""Deterministic QPACK drill engine built on top of real pylsqpack.

One :class:`Session` is one simulated QPACK connection:

* a single ``pylsqpack.Encoder`` and ``pylsqpack.Decoder``;
* an *encoder stream* lane carrying the Set Dynamic Table Capacity instruction
  and per-header encoder updates;
* a *decoder feedback* lane carrying Section Acknowledgments;
* two independent hold/release gates on those lanes;
* a scheduler that sends the fixed sample batch in order.

The drill's encoder controller tracks, from feedback bytes actually delivered
to it, the set of dynamic-reference streams whose Section Ack has not been
seen.  ``potential_blocked = |dynamic_sent - acked|`` and the scheduler never
admits another dynamic-dependent stream while that reaches the round cap.

The receiver side is the real ``pylsqpack.Decoder``: a header block that
references dynamic entries whose encoder-stream instructions have not arrived
raises ``StreamBlocked``; after the encoder lane is pumped,
``feed_encoder`` reports the unblocked stream ids and ``resume_header``
completes the real decode.  Static-only blocks (the manifest, and the first
literal occurrence of the long headers) decode immediately.
"""

from __future__ import annotations

import itertools
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

import pylsqpack

from . import qpack_wire as wire
from .samples import SAMPLES, Sample

# Stream lifecycle phases
PENDING = "pending"            # not encoded yet
WAIT_CAP = "wait_cap"           # controller budget denied (encoded or not)
SENT = "sent"                   # block handed to decoder, outcome pending
BLOCKED = "blocked"             # decoder raised StreamBlocked, waiting enc stream
DECODED = "decoded"             # real decode finished and headers verified
FAILED = "failed"


@dataclass
class Chunk:
    id: int
    channel: str  # "encoder" | "feedback"
    seq: int
    label: str
    data: bytes
    origin_sid: int | None
    parse: list[dict[str, Any]]
    delivered: bool = False
    delivery_tick: int | None = None
    # Encoder-stream chunks may leave the gate in slices: ``sent_bytes`` is the
    # prefix of ``data`` already handed to the decoder.  The remaining suffix
    # stays queued and a later send continues from this offset (no resend).
    sent_bytes: int = 0

    @property
    def remaining_bytes(self) -> int:
        return len(self.data) - self.sent_bytes

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "channel": self.channel,
            "seq": self.seq,
            "label": self.label,
            "bytes": len(self.data),
            "sent_bytes": self.sent_bytes,
            "remaining_bytes": self.remaining_bytes,
            "hex": self.data.hex(),
            "origin_sid": self.origin_sid,
            "delivered": self.delivered,
            "delivery_tick": self.delivery_tick,
            "parse": self.parse,
        }


@dataclass
class StreamRuntime:
    sample: Sample
    sid: int
    phase: str = PENDING
    send_order: int | None = None
    decode_order: int | None = None
    artifact_ready: bool = False
    block: bytes = b""
    enc_data: bytes = b""
    block_bytes: int = 0
    enc_update_bytes: int = 0
    feedback_bytes: int = 0
    uses_dynamic: bool | None = None
    block_structure: dict[str, Any] | None = None
    enc_structure: list[dict[str, Any]] | None = None
    block_hex: str = ""
    enc_hex: str = ""
    feedback_hex: str = ""
    decoded_headers: list[list[str]] | None = None
    verified: bool | None = None
    error: str | None = None
    was_blocked: bool = False
    was_cap_deferred: bool = False
    blocked_tick: int | None = None
    decoded_tick: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "sample_id": self.sample.id,
            "sid": self.sid,
            "kind": self.sample.kind,
            "title": self.sample.title,
            "blurb": self.sample.blurb,
            "group": self.sample.group,
            "rank": self.sample.rank,
            "budget_expected": self.sample.budget_expected,
            "phase": self.phase,
            "send_order": self.send_order,
            "decode_order": self.decode_order,
            "raw_field_bytes": self.sample.raw_field_bytes,
            "http1_wire_bytes": self.sample.http1_wire_bytes,
            "block_bytes": self.block_bytes,
            "enc_update_bytes": self.enc_update_bytes,
            "feedback_bytes": self.feedback_bytes,
            "uses_dynamic": self.uses_dynamic,
            "block_hex": self.block_hex,
            "enc_hex": self.enc_hex,
            "feedback_hex": self.feedback_hex,
            "block_structure": self.block_structure,
            "enc_structure": self.enc_structure,
            "expected_headers": [[n, v] for n, v in self.sample.headers],
            "decoded_headers": self.decoded_headers,
            "verified": self.verified,
            "error": self.error,
            "was_blocked": self.was_blocked,
            "was_cap_deferred": self.was_cap_deferred,
            "blocked_tick": self.blocked_tick,
            "decoded_tick": self.decoded_tick,
        }


class Session:
    def __init__(
        self,
        cap: int = 2,
        hold_encoder: bool = True,
        hold_feedback: bool = False,
        table_capacity: int = 4096,
    ) -> None:
        if not 0 <= cap <= 16:
            raise ValueError("cap must be between 0 and 16")
        if not 64 <= table_capacity <= 65536:
            raise ValueError("table_capacity must be between 64 and 65536")

        self.id = uuid.uuid4().hex[:8]
        self.cap = cap
        self.table_capacity = table_capacity
        self.created_monotonic = time.monotonic()
        self.lock = threading.RLock()

        # Real pylsqpack codec pair.  The round cap is wired into both sides
        # exactly like a QPACK settings exchange: the decoder's
        # SETTINGS_QPACK_MAX_BLOCKED_STREAMS and the encoder's applied setting.
        self.encoder = pylsqpack.Encoder()
        self.decoder = pylsqpack.Decoder(table_capacity, cap)
        tsu = self.encoder.apply_settings(table_capacity, cap)

        self.streams: dict[int, StreamRuntime] = {
            s.stream_id: StreamRuntime(sample=s, sid=s.stream_id) for s in SAMPLES
        }
        self.order: list[int] = [s.stream_id for s in SAMPLES]

        self.enc_gate_held = bool(hold_encoder)
        self.fb_gate_held = bool(hold_feedback)
        self.enc_queue: list[Chunk] = []
        self.fb_queue: list[Chunk] = []
        self.chunks: list[Chunk] = []

        self.tick = 0
        self.last_action = "created"
        self.events: list[dict[str, Any]] = []
        self.decode_order: list[int] = []
        self.acked_sids: set[int] = set()
        self.insert_count_ack = 0
        self.dynamic_sent: set[int] = set()
        self.max_potential = 0
        self.receiver_block_events = 0

        # On-demand prefix delivery (encoder gate held, operator picks a
        # blocked download): counters across the whole session, plus the
        # detailed result of every request (including no-op reselects).
        self.prefix_ops: list[dict[str, Any]] = []
        self.prefix_calls_total = 0       # decoder.feed_encoder calls made by prefix sends
        self.prefix_bytes_total = 0       # encoder bytes actually fed by prefix sends
        self._prefix_op_ids = itertools.count(1)

        self._chunk_ids = itertools.count(1)
        self._enc_seq = 0
        self._fb_seq = 0
        self._event_ids = itertools.count(1)
        self._send_seq = 0

        self._add_event(
            "connection",
            f"模拟 QPACK 连接建立：解码端设置 MAX_BLOCKED_STREAMS={cap}、"
            f"动态表容量 {table_capacity}B；编码端 apply_settings 使用同一上限",
            level="info",
        )
        if tsu:
            try:
                tsu_parse = wire.parse_encoder_stream(tsu)
            except wire.WireParseError:
                tsu_parse = []
            ch = self._make_chunk(
                "encoder",
                "Set Dynamic Table Capacity（动态表容量通告）",
                tsu,
                origin_sid=None,
                parse=tsu_parse,
            )
            self.enc_queue.append(ch)
            self._add_event(
                "encoder",
                f"编码流产生首个指令 Set Dynamic Table Capacity={table_capacity}"
                f"（{len(tsu)}B：{tsu.hex()}）；编码流闸门当前"
                f"{'【扣住】，字节排队不下发' if self.enc_gate_held else '【放行】'}",
                level="enc",
            )

        # Initial channel state: an open gate drains immediately.
        if not self.enc_gate_held:
            self._pump_encoder()
        if not self.fb_gate_held:
            self._pump_feedback()

    # ------------------------------------------------------------------ utils
    def _add_event(
        self,
        channel: str,
        message: str,
        level: str = "info",
        **detail: Any,
    ) -> dict[str, Any]:
        ev = {
            "id": next(self._event_ids),
            "tick": self.tick,
            "elapsed_ms": int((time.monotonic() - self.created_monotonic) * 1000),
            "channel": channel,
            "level": level,
            "message": message,
        }
        if detail:
            ev["detail"] = detail
        self.events.append(ev)
        return ev

    def _make_chunk(
        self,
        channel: str,
        label: str,
        data: bytes,
        origin_sid: int | None,
        parse: list[dict[str, Any]] | None = None,
    ) -> Chunk:
        if channel == "encoder":
            self._enc_seq += 1
            seq = self._enc_seq
        else:
            self._fb_seq += 1
            seq = self._fb_seq
        ch = Chunk(
            id=next(self._chunk_ids),
            channel=channel,
            seq=seq,
            label=label,
            data=data,
            origin_sid=origin_sid,
            parse=parse or [],
        )
        self.chunks.append(ch)
        return ch

    @property
    def potential_blocked(self) -> int:
        """Encoder-controller view: transmitted dynamic streams without a
        Section Acknowledgment delivered through the feedback gate."""
        return len(self.dynamic_sent - self.acked_sids)

    def _record_potential(self) -> None:
        self.max_potential = max(self.max_potential, self.potential_blocked)

    # ------------------------------------------------------------------ gates
    def set_gate(self, channel: str, held: bool) -> dict[str, Any]:
        with self.lock:
            if channel == "encoder":
                changed = self.enc_gate_held != held
                self.enc_gate_held = held
                if changed:
                    queued = sum(c.remaining_bytes for c in self.enc_queue)
                    self._add_event(
                        "gate",
                        f"编码流闸门 → {'扣住' if held else '放行'}；"
                        f"队列中尚有 {len(self.enc_queue)} 个块 / {queued}B（按未发剩余字节计）",
                        level="gate",
                    )
                if not held:
                    self._pump_encoder()
            elif channel == "feedback":
                changed = self.fb_gate_held != held
                self.fb_gate_held = held
                if changed:
                    queued = sum(len(c.data) for c in self.fb_queue)
                    self._add_event(
                        "gate",
                        f"解码反馈闸门 → {'扣住' if held else '放行'}；"
                        f"队列中尚有 {len(self.fb_queue)} 个反馈块 / {queued}B",
                        level="gate",
                    )
                if not held:
                    self._pump_feedback()
            else:
                raise ValueError(f"unknown channel {channel!r}")
            self.last_action = "gate"
            return self.snapshot()

    def _deliver_encoder_bytes(self, ch: Chunk, payload: bytes, reason: str) -> list[int]:
        """Hand one byte slice of an encoder-stream chunk to the real decoder.

        ``payload`` must be the next contiguous slice after ``ch.sent_bytes``;
        ls-qpack buffers partial instructions internally, so slices are free to
        end in the middle of an instruction.  Returns the stream ids the
        decoder reports as unblocked by this slice.
        """
        if not payload:
            return []
        assert ch.sent_bytes + len(payload) <= len(ch.data)
        ch.sent_bytes += len(payload)
        if ch.sent_bytes == len(ch.data):
            ch.delivered = True
            ch.delivery_tick = self.tick
        self._add_event(
            "encoder",
            f"编码流{reason}下发 #{ch.seq}「{ch.label}」{len(payload)}B"
            f"（块内偏移 {ch.sent_bytes - len(payload)}..{ch.sent_bytes}/{len(ch.data)}，"
            f"{payload.hex()[:56]}{'…' if len(payload) > 28 else ''}）",
            level="enc",
            chunk_id=ch.id,
        )
        try:
            unblocked = self.decoder.feed_encoder(payload)
        except pylsqpack.EncoderStreamError as exc:
            self._add_event("encoder", f"编码流被 pylsqpack 拒绝：{exc}", level="error")
            raise
        if unblocked:
            self._add_event(
                "decoder",
                f"编码流处理完成，pylsqpack 报告解除阻塞的流：{unblocked}",
                level="ok",
                unblocked=list(unblocked),
            )
        for sid in unblocked:
            self._resume_stream(sid)
        return list(unblocked)

    def _pump_encoder(self) -> None:
        """Deliver queued encoder-stream bytes to the real decoder and resume
        every stream pylsqpack reports as unblocked.

        Chunks that previously left the gate as an on-demand prefix keep their
        unsent suffix queued; the pump continues from that offset and never
        re-sends the delivered prefix.
        """
        while self.enc_queue and not self.enc_gate_held:
            ch = self.enc_queue[0]
            payload = ch.data[ch.sent_bytes:]
            self._deliver_encoder_bytes(ch, payload, reason="放行")
            if ch.remaining_bytes == 0:
                self.enc_queue.pop(0)
            else:
                # A zero-byte feed should never happen; guard against a hot loop.
                break
        # Resumed decodes may have produced feedback; drain it if the gate open.
        if not self.fb_gate_held and self.fb_queue:
            self._pump_feedback()

    def _pump_feedback(self) -> None:
        """Deliver queued decoder feedback to the real encoder and update the
        controller's acknowledgment accounting from the parsed instructions."""
        while self.fb_queue and not self.fb_gate_held:
            ch = self.fb_queue.pop(0)
            ch.delivered = True
            ch.delivery_tick = self.tick
            summary = wire.feedback_summary(ch.parse)
            self._add_event(
                "feedback",
                f"解码反馈送达编码端 #{ch.seq}（stream {ch.origin_sid}）"
                f"{len(ch.data)}B：{ch.data.hex()} → {summary}",
                level="ack",
                chunk_id=ch.id,
            )
            try:
                self.encoder.feed_decoder(ch.data)
            except pylsqpack.DecoderStreamError as exc:
                self._add_event("feedback", f"编码端拒绝反馈：{exc}", level="error")
                raise
            for ins in ch.parse:
                if ins["kind"] == "section_ack":
                    sid = ins["stream_id"]
                    self.acked_sids.add(sid)
                    rt = self.streams.get(sid)
                    self._add_event(
                        "cap",
                        f"编码端登记确认：stream {sid}"
                        f"（{rt.sample.id if rt else '?'}）的头块已解码；"
                        f"潜在阻塞流 {self.potential_blocked}/{self.cap}",
                        level="ack",
                        acked_sids=sorted(self.acked_sids),
                        potential=self.potential_blocked,
                    )
                    self._record_potential()
                elif ins["kind"] == "insert_count_increment":
                    self.insert_count_ack += ins["increment"]
                    self._add_event(
                        "cap",
                        f"编码端收到 Insert Count Increment +{ins['increment']}"
                        f"（累计 {self.insert_count_ack}）",
                        level="ack",
                    )
                elif ins["kind"] == "stream_cancellation":
                    self._add_event(
                        "feedback",
                        f"编码端收到 Stream Cancellation stream {ins['stream_id']}",
                        level="warn",
                    )

    # -------------------------------------------------- on-demand prefix send
    def _pending_encoder_view(self) -> dict[str, Any]:
        """The encoder-stream bytes still behind the held gate, as one
        contiguous pending block spanning the queued chunks."""
        segments: list[dict[str, Any]] = []
        data = bytearray()
        insert_boundaries: list[int] = []  # global offsets ending an insert
        for ch in self.enc_queue:
            start = len(data)
            payload = ch.data[ch.sent_bytes:]
            data.extend(payload)
            segments.append(
                {
                    "chunk_id": ch.id,
                    "seq": ch.seq,
                    "label": ch.label,
                    "origin_sid": ch.origin_sid,
                    "start": start,
                    "end": len(data),
                    "bytes": len(payload),
                }
            )
            # Only whole, still-unsent instructions have parse metadata; the
            # first queued chunk can be a suffix whose earlier instructions
            # already left as a prefix, in which case its parse list no longer
            # aligns and we simply skip boundary collection inside it.
            if ch.sent_bytes == 0:
                offset = start
                for ins in ch.parse:
                    offset += ins.get("bytes", 0)
                    if ins["kind"] != "set_dynamic_table_capacity":
                        insert_boundaries.append(offset)
        return {
            "data": bytes(data),
            "segments": segments,
            "insert_boundaries": insert_boundaries,
        }

    def _oracle_minimal_prefix(self, sid: int, pending: bytes) -> int:
        """Replay the whole connection on throwaway decoders and measure the
        shortest encoder-stream prefix (from the current gate position) that
        lets the selected blocked stream finish via ``resume_header``.

        The probe only *reads* session state: the production decoder/encoder
        pair is never touched, so an on-demand request cannot corrupt the run.
        Candidate cuts are instruction boundaries -- ls-qpack buffers partial
        instructions, so a cut inside one cannot unblock anything anyway.

        A suffix chunk whose first instructions already left in an earlier
        prefix has no parse metadata for its remaining bytes; in that case the
        boundary list can only cover later chunks.  A full-pending replay
        baseline therefore guards the result: if the target cannot be resumed
        at the last known boundary, the whole pending block is the answer.
        """
        boundaries = self._pending_encoder_view()["insert_boundaries"]
        candidates = sorted({b for b in boundaries if 0 < b <= len(pending)})
        if not candidates or candidates[-1] != len(pending):
            candidates.append(len(pending))

        def replay(cut: int) -> bool:
            scout = pylsqpack.Decoder(self.table_capacity, max(self.cap, 1))
            for ch in self.chunks:
                if ch.channel == "encoder" and ch.sent_bytes:
                    scout.feed_encoder(ch.data[: ch.sent_bytes])
            for rt_sid in self.order:
                rt = self.streams[rt_sid]
                if rt.send_order is not None and rt.block:
                    try:
                        scout.feed_header(rt_sid, rt.block)
                    except pylsqpack.StreamBlocked:
                        pass
            if cut:
                scout.feed_encoder(pending[:cut])
            try:
                scout.resume_header(sid)
                return True
            except pylsqpack.StreamBlocked:
                return False

        if not replay(len(pending)):
            # Even every detained byte cannot unblock this stream.
            return -1
        for cut in candidates:
            if replay(cut):
                return cut
        return len(pending)

    def send_prefix_for_stream(self, sid: int) -> dict[str, Any]:
        """Operator override while the encoder gate stays held: send only the
        shortest byte prefix of the pending encoder block that unblocks the
        selected (still blocked) download, then resume every stream the real
        pylsqpack decoder reports unblocked.

        Streams whose dependencies are already satisfied resume as usual; the
        feedback gate is untouched, so detained acknowledgments cannot release
        controller budget early.  Returns a structured result describing what
        actually happened (including no-op reselects).
        """
        with self.lock:
            self.tick += 1
            op_id = next(self._prefix_op_ids)
            result: dict[str, Any] = {
                "op_id": op_id,
                "requested_sid": sid,
                "requested_id": self.streams[sid].sample.id if sid in self.streams else None,
                "reselect": False,
                "sent": False,
                "fed_bytes": 0,
                "decoder_calls": 0,
                "remaining_bytes": 0,
                "resumed_sids": [],
                "resumed_ids": [],
                "reason": "",
            }
            if sid not in self.streams:
                result["reselect"] = True
                result["reason"] = f"stream {sid} 不在本批次中，请重选"
                self._record_prefix_op(result, level="warn")
                self.last_action = "prefix_reselect"
                return self._prefix_response(result)

            rt = self.streams[sid]
            if rt.phase != BLOCKED:
                result["reselect"] = True
                result["reason"] = (
                    f"{rt.sample.id}（stream {sid}）当前状态为 {rt.phase}，"
                    "已不在等待表项，未发送任何字节；请改选仍在阻塞的下载流"
                )
                self._add_event("prefix", result["reason"], level="warn", sid=sid)
                self._record_prefix_op(result, level="warn")
                self.last_action = "prefix_reselect"
                return self._prefix_response(result)

            if not self.enc_gate_held:
                result["reselect"] = True
                result["reason"] = "编码流闸门处于放行状态，队列会自动排空，无需按需续送"
                self._add_event("prefix", result["reason"], level="warn", sid=sid)
                self._record_prefix_op(result, level="warn")
                self.last_action = "prefix_reselect"
                return self._prefix_response(result)

            view = self._pending_encoder_view()
            pending = view["data"]
            result["remaining_bytes"] = len(pending)
            if not pending:
                result["reselect"] = True
                result["reason"] = (
                    f"{rt.sample.id} 虽处于阻塞态，但编码流队列已无待发字节，无法构造续送前缀"
                )
                self._add_event("prefix", result["reason"], level="error", sid=sid)
                self._record_prefix_op(result, level="error")
                self.last_action = "prefix_reselect"
                return self._prefix_response(result)

            cut = self._oracle_minimal_prefix(sid, pending)
            if cut <= 0:
                result["reselect"] = True
                result["reason"] = (
                    f"即使下发编码流全部 {len(pending)}B 也无法解开 {rt.sample.id}，"
                    "请重选或检查队列"
                )
                self._add_event("prefix", result["reason"], level="error", sid=sid)
                self._record_prefix_op(result, level="error")
                self.last_action = "prefix_reselect"
                return self._prefix_response(result)

            # Deliver exactly ``cut`` contiguous bytes across queued chunks.
            # The gate stays held: we never invoke the regular pump here.
            target_cut = cut
            sent_total = 0
            calls = 0
            resumed: list[int] = []
            for ch in list(self.enc_queue):
                if sent_total >= target_cut:
                    break
                avail = ch.remaining_bytes
                take = min(avail, target_cut - sent_total)
                payload = ch.data[ch.sent_bytes : ch.sent_bytes + take]
                unblocked = self._deliver_encoder_bytes(
                    ch, payload, reason=f"按需续送（目标 {rt.sample.id}）"
                )
                calls += 1
                sent_total += take
                resumed.extend(u for u in unblocked if u not in resumed)
                if ch.remaining_bytes == 0:
                    self.enc_queue.remove(ch)

            self.prefix_bytes_total += sent_total
            self.prefix_calls_total += calls
            result.update(
                sent=True,
                fed_bytes=sent_total,
                decoder_calls=calls,
                resumed_sids=resumed,
                resumed_ids=[self.streams[x].sample.id for x in resumed],
                remaining_bytes=sum(c.remaining_bytes for c in self.enc_queue),
                reason=(
                    f"已在不松开编码流闸门的前提下续送 {sent_total}B 最短前缀"
                    f"（待发块共 {len(pending)}B），pylsqpack 续解 {len(resumed)} 条流"
                ),
            )
            self._add_event(
                "prefix",
                f"按需续送 {rt.sample.id}（stream {sid}）：仅送入编码流队首 "
                f"{sent_total}/{len(pending)}B（{calls} 次 feed_encoder），"
                f"闸门保持扣住；实际续解流 {result['resumed_ids'] or '无'}，"
                f"剩余 {result['remaining_bytes']}B 留队，前缀不重发",
                level="prefix",
                sid=sid,
                fed_bytes=sent_total,
                remaining_bytes=result["remaining_bytes"],
                resumed=result["resumed_ids"],
            )
            self._record_prefix_op(result, level="prefix")
            self.last_action = "prefix_sent"
            self._record_potential()
            return self._prefix_response(result)

    def _record_prefix_op(self, result: dict[str, Any], level: str) -> None:
        snap = {
            **result,
            "tick": self.tick,
            "gate_encoder_held": self.enc_gate_held,
            "gate_feedback_held": self.fb_gate_held,
            "potential_blocked": self.potential_blocked,
            "level": level,
        }
        self.prefix_ops.append(snap)

    def _prefix_response(self, result: dict[str, Any]) -> dict[str, Any]:
        return {"prefix_result": result, "session": self.snapshot()}

    # ------------------------------------------------------------- codec path
    def _classify_dynamic(self, block: bytes) -> bool:
        """Ground-truth dependency check with a throwaway decoder that has
        never seen the encoder stream.  ``StreamBlocked`` means the block
        references missing dynamic-table entries."""
        probe = pylsqpack.Decoder(self.table_capacity, 64)
        try:
            probe.feed_header(0, block)
            return False
        except pylsqpack.StreamBlocked:
            return True
        # Any other failure is a real malformed block and must surface.
        raise

    def _prepare(self, rt: StreamRuntime) -> None:
        """Run the real pylsqpack encoder for this sample and inspect output."""
        enc_data, block = self.encoder.encode(rt.sid, rt.sample.codec_headers())
        # NOTE: pylsqpack Encoder.encode returns (encoder_stream_data, block).
        rt.enc_data = enc_data
        rt.block = block
        rt.block_bytes = len(block)
        rt.enc_update_bytes = len(enc_data)
        rt.block_hex = block.hex()
        rt.enc_hex = enc_data.hex()
        try:
            rt.block_structure = wire.parse_header_block(block)
        except wire.WireParseError as exc:
            rt.block_structure = {"parse_error": str(exc)}
        try:
            rt.enc_structure = wire.parse_encoder_stream(enc_data) if enc_data else []
        except wire.WireParseError as exc:
            rt.enc_structure = [{"parse_error": str(exc)}]
        rt.uses_dynamic = self._classify_dynamic(block)
        rt.artifact_ready = True
        self._add_event(
            "encode",
            f"编码端编码 {rt.sample.id}（stream {rt.sid}）：头块 {len(block)}B"
            f"（{'含动态表引用' if rt.uses_dynamic else '不依赖动态表'}），"
            f"编码流表更新 {len(enc_data)}B",
            level="enc",
            sample_id=rt.sample.id,
            block_bytes=len(block),
            enc_bytes=len(enc_data),
            uses_dynamic=rt.uses_dynamic,
        )

    def _budget_available(self, rt: StreamRuntime) -> bool:
        if self.cap <= 0:
            # cap 0: the wired pylsqpack encoder is configured with
            # blocked_streams=0 and emits self-contained literal blocks; the
            # forecast for our batch agrees (verified by the oracle).
            return True
        if rt.artifact_ready and rt.uses_dynamic is False:
            return True
        return self.potential_blocked < self.cap

    def _transmit(self, rt: StreamRuntime) -> None:
        """Put the encoded artifacts on the simulated wire and hand the block
        to the session decoder."""
        self._send_seq += 1
        rt.send_order = self._send_seq
        rt.phase = SENT

        if rt.enc_data:
            try:
                enc_parse = wire.parse_encoder_stream(rt.enc_data)
            except wire.WireParseError:
                enc_parse = []
            ch = self._make_chunk(
                "encoder",
                f"{rt.sample.id} 表更新指令",
                rt.enc_data,
                origin_sid=rt.sid,
                parse=enc_parse,
            )
            self.enc_queue.append(ch)

        if rt.uses_dynamic:
            self.dynamic_sent.add(rt.sid)
        self._record_potential()

        # An open encoder lane carries the bytes immediately (including the
        # table updates produced by this very encode, before the block).
        if not self.enc_gate_held:
            self._pump_encoder()

        self._add_event(
            "stream",
            f"响应头块上线：{rt.sample.id} / stream {rt.sid}（发送序 #{rt.send_order}）"
            f"→ 接收端 pylsqpack.Decoder.feed_header",
            level="stream",
            sample_id=rt.sample.id,
            sid=rt.sid,
        )

        try:
            feedback, headers = self.decoder.feed_header(rt.sid, rt.block)
        except pylsqpack.StreamBlocked:
            rt.phase = BLOCKED
            rt.was_blocked = True
            rt.blocked_tick = self.tick
            self.receiver_block_events += 1
            self._add_event(
                "decoder",
                f"接收端解码 {rt.sample.id}（stream {rt.sid}）时抛出 StreamBlocked："
                f"头块引用的动态表项尚未经编码流送达 → 该流进入阻塞等待"
                f"（当前接收端阻塞流事件累计 {self.receiver_block_events}）",
                level="block",
                sample_id=rt.sample.id,
                sid=rt.sid,
                potential=self.potential_blocked,
                cap=self.cap,
            )
            return
        except Exception as exc:  # codec failure must be visible, not silent
            rt.phase = FAILED
            rt.error = f"{type(exc).__name__}: {exc}"
            self._add_event("decoder", f"{rt.sample.id} 解码失败：{rt.error}", level="error")
            raise

        self._on_decoded(rt, feedback, headers, resumed=False)

    def _resume_stream(self, sid: int) -> None:
        rt = self.streams.get(sid)
        if rt is None:
            return
        try:
            feedback, headers = self.decoder.resume_header(sid)
        except pylsqpack.StreamBlocked:
            rt.phase = BLOCKED
            self._add_event("decoder", f"stream {sid} resume 仍阻塞", level="warn")
            return
        except Exception as exc:
            rt.phase = FAILED
            rt.error = f"{type(exc).__name__}: {exc}"
            self._add_event("decoder", f"stream {sid} resume 失败：{rt.error}", level="error")
            raise
        self._on_decoded(rt, feedback, headers, resumed=True)

    def _on_decoded(
        self,
        rt: StreamRuntime,
        feedback: bytes,
        headers: list[tuple[bytes, bytes]],
        resumed: bool,
    ) -> None:
        decoded = [[k.decode("utf-8", "replace"), v.decode("utf-8", "replace")] for k, v in headers]
        rt.decoded_headers = decoded
        rt.feedback_bytes = len(feedback)
        rt.feedback_hex = feedback.hex()
        rt.decode_order = len(self.decode_order) + 1
        rt.phase = DECODED
        rt.decoded_tick = self.tick
        self.decode_order.append(rt.sid)

        expected = [[n, v] for n, v in rt.sample.headers]
        rt.verified = decoded == expected

        if feedback:
            try:
                fb_parse = wire.parse_feedback(feedback)
            except wire.WireParseError:
                fb_parse = []
            ch = self._make_chunk(
                "feedback",
                f"{rt.sample.id} 的 Section Acknowledgment",
                feedback,
                origin_sid=rt.sid,
                parse=fb_parse,
            )
            self.fb_queue.append(ch)
            self._add_event(
                "decoder",
                f"接收端{'续解' if resumed else '解出'} {rt.sample.id}"
                f"（stream {rt.sid}）：解码顺序 #{rt.decode_order}，"
                f"{len(decoded)} 个头，响应头核对 {'✓ 完全一致' if rt.verified else '✗ 不一致'}；"
                f"生成反馈 {len(feedback)}B（{feedback.hex()}），反馈流"
                f"{'【扣住】排队' if self.fb_gate_held else '【放行】立即回送编码端'}",
                level="ok" if rt.verified else "error",
                sample_id=rt.sample.id,
                decode_order=rt.decode_order,
                verified=rt.verified,
                feedback_hex=feedback.hex(),
            )
            if not self.fb_gate_held:
                self._pump_feedback()
        else:
            self._add_event(
                "decoder",
                f"接收端解出 {rt.sample.id}（stream {rt.sid}）：解码顺序 #{rt.decode_order}，"
                f"{len(decoded)} 个头，响应头核对 {'✓ 完全一致' if rt.verified else '✗ 不一致'}；"
                f"该块不引用动态表，pylsqpack 未产生 Section Ack 反馈",
                level="ok" if rt.verified else "error",
                sample_id=rt.sample.id,
                decode_order=rt.decode_order,
                verified=rt.verified,
            )

        if not rt.verified:
            self._add_event(
                "verify",
                f"{rt.sample.id} 解出的响应头与样例定义不一致，请检查编解码",
                level="error",
                expected=expected,
                decoded=decoded,
            )

    # --------------------------------------------------------------- scheduler
    def step(self) -> dict[str, Any]:
        """Advance the simulation by one scheduling iteration.

        Open lanes are drained first; then the earliest sample that can make
        progress is prepared/admitted/transmitted (or parked by the cap).
        """
        with self.lock:
            self.tick += 1
            if not self.enc_gate_held:
                self._pump_encoder()
            if not self.fb_gate_held:
                self._pump_feedback()

            action = self._schedule_one()
            self.last_action = action or "idle"
            self._record_potential()
            return self.snapshot()

    def _schedule_one(self) -> str | None:
        for sid in self.order:
            rt = self.streams[sid]
            if rt.phase in (DECODED, FAILED, BLOCKED, SENT):
                # BLOCKED/SENT are resolved only by lane pumps / decoder calls.
                continue

            if rt.phase == WAIT_CAP:
                if not self._budget_available(rt):
                    continue  # still no budget; let later independent samples go
                if not rt.artifact_ready:
                    self._prepare(rt)
                self._transmit(rt)
                return "released_from_cap"

            # PENDING
            if rt.sample.budget_expected and self.cap > 0 and self.potential_blocked >= self.cap:
                rt.phase = WAIT_CAP
                rt.was_cap_deferred = True
                self._add_event(
                    "cap",
                    f"编码端流控拦截 {rt.sample.id}（{rt.sample.title}）："
                    f"它属于重复长头组、预期引用动态表；当前按已收到的确认计算"
                    f"潜在阻塞流 = {self.potential_blocked}/{self.cap}，已达上限。"
                    f"该流暂不编码发送，在编码端等待 Section Ack 释放名额",
                    level="cap",
                    sample_id=rt.sample.id,
                    potential=self.potential_blocked,
                    cap=self.cap,
                    acked=sorted(self.acked_sids),
                )
                return "cap_deferred"

            self._prepare(rt)

            # Defensive actual-byte admission (normally agrees with forecast).
            if rt.uses_dynamic and self.cap > 0 and self.potential_blocked >= self.cap:
                rt.phase = WAIT_CAP
                rt.was_cap_deferred = True
                self._add_event(
                    "cap",
                    f"{rt.sample.id} 实际头块确认含动态引用，但预算已满 "
                    f"{self.potential_blocked}/{self.cap}，改为排队等待",
                    level="cap",
                    sample_id=rt.sample.id,
                )
                return "cap_deferred"

            self._transmit(rt)
            if rt.phase == BLOCKED:
                return "sent_blocked"
            return "launched"
        return None

    def run_until_idle(self, max_steps: int = 64) -> dict[str, Any]:
        for _ in range(max_steps):
            self.step()
            if self.last_action == "idle":
                break
        return self.snapshot()

    # -------------------------------------------------------------- snapshot
    def _stats(self) -> dict[str, Any]:
        block_bytes = sum(rt.block_bytes for rt in self.streams.values())
        table_update_bytes = sum(rt.enc_update_bytes for rt in self.streams.values())
        settings_bytes = sum(
            len(c.data) for c in self.chunks if c.channel == "encoder" and c.origin_sid is None
        )
        feedback_bytes = sum(rt.feedback_bytes for rt in self.streams.values())
        raw_field = sum(s.raw_field_bytes for s in SAMPLES)
        raw_wire = sum(s.http1_wire_bytes for s in SAMPLES)
        qpack_total = block_bytes + table_update_bytes + settings_bytes + feedback_bytes
        return {
            "raw_field_bytes": raw_field,
            "raw_http1_wire_bytes": raw_wire,
            "header_block_bytes": block_bytes,
            "table_update_bytes": table_update_bytes,
            "settings_bytes": settings_bytes,
            "feedback_bytes": feedback_bytes,
            "encoder_stream_bytes": table_update_bytes + settings_bytes,
            "qpack_total_bytes": qpack_total,
            "saved_field_bytes": raw_field - qpack_total,
            "saved_wire_bytes": raw_wire - qpack_total,
            "saving_pct_vs_field": round(100 * (raw_field - qpack_total) / raw_field, 1),
            "saving_pct_vs_wire": round(100 * (raw_wire - qpack_total) / raw_wire, 1),
            "encoder_delivered_bytes": sum(
                c.sent_bytes for c in self.chunks if c.channel == "encoder"
            ),
            "feedback_delivered_bytes": sum(
                len(c.data) for c in self.chunks if c.channel == "feedback" and c.delivered
            ),
            "prefix_feed_calls": self.prefix_calls_total,
            "prefix_feed_bytes": self.prefix_bytes_total,
            "encoder_remaining_bytes": sum(c.remaining_bytes for c in self.enc_queue),
        }

    def status(self) -> str:
        if all(rt.phase in (DECODED, FAILED) for rt in self.streams.values()):
            return "done"
        if self.tick == 0 and self._send_seq == 0:
            return "ready"
        if self.last_action == "idle":
            return "settled"
        return "active"

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            enc_q_bytes = sum(c.remaining_bytes for c in self.enc_queue)
            fb_q_bytes = sum(len(c.data) for c in self.fb_queue)
            return {
                "id": self.id,
                "cap": self.cap,
                "table_capacity": self.table_capacity,
                "tick": self.tick,
                "status": self.status(),
                "last_action": self.last_action,
                "potential_blocked": self.potential_blocked,
                "max_potential": self.max_potential,
                "acked_sids": sorted(self.acked_sids),
                "insert_count_ack": self.insert_count_ack,
                "dynamic_sent_sids": sorted(self.dynamic_sent),
                "decode_order": list(self.decode_order),
                "decode_order_ids": [self.streams[sid].sample.id for sid in self.decode_order],
                "gates": {
                    "encoder": {
                        "held": self.enc_gate_held,
                        "queue_chunks": len(self.enc_queue),
                        "queue_bytes": enc_q_bytes,
                    },
                    "feedback": {
                        "held": self.fb_gate_held,
                        "queue_chunks": len(self.fb_queue),
                        "queue_bytes": fb_q_bytes,
                    },
                },
                "streams": [self.streams[sid].to_dict() for sid in self.order],
                "order": list(self.order),
                "chunks": [c.to_dict() for c in self.chunks],
                "events": list(self.events),
                "prefix_ops": list(self.prefix_ops),
                "prefix_summary": {
                    "requests": len(self.prefix_ops),
                    "sent_requests": sum(1 for op in self.prefix_ops if op["sent"]),
                    "reselect_requests": sum(1 for op in self.prefix_ops if op["reselect"]),
                    "decoder_feed_calls": self.prefix_calls_total,
                    "fed_bytes": self.prefix_bytes_total,
                    "remaining_encoder_bytes": sum(
                        c.remaining_bytes for c in self.enc_queue
                    ),
                },
                "stats": self._stats(),
                "all_verified": all(
                    rt.verified is True for rt in self.streams.values() if rt.phase == DECODED
                )
                and all(rt.phase == DECODED for rt in self.streams.values()),
                "receiver_blocked_sids": [
                    sid for sid in self.order if self.streams[sid].was_blocked
                ],
                "cap_deferred_ids": [
                    self.streams[sid].sample.id
                    for sid in self.order
                    if self.streams[sid].was_cap_deferred
                ],
            }
