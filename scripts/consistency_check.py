#!/usr/bin/env python3
"""Deterministic checks for "one committed result per order read".

``get_transfer`` / ``list_transfers`` read the order row and its item rows with
separate SELECTs.  Under ``isolation_level=None`` each statement may see a
different committed state, so a read that straddles the origin's finalize
commit could pair ``status='pending_receiver'`` with an item already marked
``transferred``.  These checks force exactly that interleaving: the reader is
paused right before the item SELECT, a finalize commits, and the reader then
resumes.

They also check the retry/timeout rule directly at the service layer:

* a transport failure after another attempt already finalized the order returns
  the committed decision and does not write ``last_error``;
* while the origin still has no confirmed result, the order keeps its pending
  state, the error is recorded, and the papers stay paused.

Run::

    python scripts/consistency_check.py
"""

from __future__ import annotations

import sqlite3
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app.service as svc  # noqa: E402
from app.config import Settings  # noqa: E402
from app.db import init_db  # noqa: E402


def make_settings(tmp: Path, timeout: float = 2.0) -> Settings:
    return Settings(
        site_id="point-a",
        database_path=str(tmp / "a.db"),
        default_target_base_url=None,
        max_unscored=100,
        seed_count=6,
        seed_prefix="Q",
        score_min=0.0,
        score_max=100.0,
        http_timeout=timeout,
        recovery_enabled=False,
        recovery_interval_seconds=60.0,
    )


class _PauseBeforeItems:
    """Connection wrapper that pauses the reader just before item SELECTs."""

    def __init__(self, real: Any, reader_ident: int, paused: threading.Event, release: threading.Event) -> None:
        self.real = real
        self.reader_ident = reader_ident
        self.paused = paused
        self.release = release

    def execute(self, sql: str, params: Any = ()) -> Any:
        if "FROM transfer_items" in sql and threading.get_ident() == self.reader_ident:
            self.paused.set()
            assert self.release.wait(5), "finalizer did not commit in time"
        return self.real.execute(sql, params)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.real, name)


def check_single_read_straddle(settings: Settings, order_no: str) -> None:
    real_connect = svc.connect
    paused, release = threading.Event(), threading.Event()
    reader_ident = threading.get_ident()
    svc.connect = lambda path: _PauseBeforeItems(real_connect(path), reader_ident, paused, release)
    try:
        def finalize() -> None:
            assert paused.wait(5)
            svc.finalize_origin_from_receiver(settings, order_no, {"decision": "accepted", "paper_nos": ["Q-006"]})
            release.set()

        thread = threading.Thread(target=finalize)
        thread.start()
        order = svc.get_transfer(settings, order_no)
        thread.join()
    finally:
        svc.connect = real_connect

    dispositions = {item["paper_no"]: item["disposition"] for item in order["items"]}
    assert order["status"] in {"pending_receiver", "accepted"}, order["status"]
    if order["status"] == "pending_receiver":
        assert "transferred" not in dispositions.values(), (
            "status pending_receiver paired with an already-transferred item: "
            f"{order['status']} {dispositions}"
        )
        assert order["transferred_paper_nos"] == [], order
    else:
        assert order["transferred_paper_nos"] == ["Q-006"], order
        assert dispositions.get("Q-006") == "transferred", order


def check_list_straddle(settings: Settings, order_no: str) -> None:
    real_connect = svc.connect
    paused, release = threading.Event(), threading.Event()
    reader_ident = threading.get_ident()
    svc.connect = lambda path: _PauseBeforeItems(real_connect(path), reader_ident, paused, release)
    try:
        def finalize() -> None:
            assert paused.wait(5)
            svc.finalize_origin_from_receiver(settings, order_no, {"decision": "accepted", "paper_nos": ["Q-006"]})
            release.set()

        thread = threading.Thread(target=finalize)
        thread.start()
        orders = svc.list_transfers(settings)
        thread.join()
    finally:
        svc.connect = real_connect

    target = next(order for order in orders if order["order_no"] == order_no)
    dispositions = {item["paper_no"]: item["disposition"] for item in target["items"]}
    if target["status"] == "pending_receiver":
        assert "transferred" not in dispositions.values(), f"list straddle: {target['status']} {dispositions}"
        assert target["transferred_paper_nos"] == [], target
    else:
        assert target["transferred_paper_nos"] == ["Q-006"], target
        assert dispositions.get("Q-006") == "transferred", target


class _CommitThenHangReceiver:
    """HTTP receiver that commits the decision, then delays its reply."""

    def __init__(self) -> None:
        import json
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        outer = self
        self.store: dict[str, dict[str, Any]] = {}
        self.calls = 0
        self.lock = threading.Lock()

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args: Any) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("content-length", "0"))
                body = json.loads(self.rfile.read(length) or b"{}")
                with outer.lock:
                    outer.calls += 1
                    call = outer.calls
                order_no = body["order_no"]
                outer.store.setdefault(order_no, {"decision": "accepted", "paper_nos": body.get("paper_nos") or []})
                if call == 1:
                    time.sleep(1.5)  # outlive the origin's short timeout
                data = json.dumps(outer.store[order_no]).encode()
                try:
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                except OSError:
                    pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def check_retry_then_old_timeout(settings: Settings) -> None:
    receiver = _CommitThenHangReceiver()
    url = f"http://127.0.0.1:{receiver.port}"
    outcome: dict[str, Any] = {}

    def old_request() -> None:
        try:
            outcome["result"] = svc.create_and_dispatch(settings, "TR-SLOW-1", ["Q-004", "Q-005"], url)
        except svc.ApiError as exc:
            outcome["error"] = exc

    try:
        thread = threading.Thread(target=old_request)
        thread.start()
        deadline = time.time() + 5
        while receiver.calls < 1 and time.time() < deadline:
            time.sleep(0.01)
        assert receiver.calls >= 1, "old request never reached the receiver"

        retried = svc.retry_transfer(settings, "TR-SLOW-1")
        assert retried["status"] == "accepted" and retried["transferred_paper_nos"] == ["Q-004", "Q-005"], retried
        time.sleep(0.1)  # let the retry's commit land before the old call times out
        thread.join(timeout=10)
        assert not thread.is_alive(), "old request did not finish"

        assert "error" not in outcome, f"old request reported an error after retry committed: {outcome.get('error')}"
        old = outcome["result"]
        assert old["status"] == "accepted", old
        assert old["transferred_paper_nos"] == ["Q-004", "Q-005"], old

        final = svc.get_transfer(settings, "TR-SLOW-1")
        assert final["status"] == "accepted", final
        assert final["last_error"] is None, final
        assert svc.get_paper(settings, "Q-004")["status"] == "transferred_out"
    finally:
        receiver.close()


class _NeverAnswerReceiver:
    """HTTP receiver that accepts the connection but never sends a response."""

    def __init__(self) -> None:
        import json
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        outer = self
        self.orders: list[str] = []

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args: Any) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("content-length", "0"))
                body = json.loads(self.rfile.read(length) or b"{}")
                outer.orders.append(body.get("order_no", ""))
                time.sleep(1.5)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def check_unknown_stays_paused(settings: Settings) -> None:
    receiver = _NeverAnswerReceiver()
    url = f"http://127.0.0.1:{receiver.port}"
    try:
        try:
            svc.create_and_dispatch(settings, "TR-UNKNOWN-1", ["Q-002"], url)
            raise AssertionError("expected a receipt-unknown error")
        except svc.ApiError as exc:
            assert exc.code == "transfer_receipt_uncertain", exc.code
            order = svc.get_transfer(settings, "TR-UNKNOWN-1")
            assert order["status"] == "pending_receiver", order
            assert order["paused_paper_nos"] == ["Q-002"], order
            assert order["last_error"], order
        try:
            svc.open_paper(settings, "Q-002")
            raise AssertionError("paused paper must not open")
        except svc.ApiError as exc:
            assert exc.code == "paper_transfer_paused", exc.code
    finally:
        receiver.close()


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="grading-consistency-"))
    print(f"临时 SQLite 目录: {tmp}")

    # Snapshot tests: fresh seeds per scenario so paper states stay simple.
    settings = make_settings(tmp)
    init_db(settings)
    svc.open_paper(settings, "Q-001")
    svc.create_transfer(settings, "TR-SNAP-1", ["Q-001", "Q-006"], "http://example.invalid")
    check_single_read_straddle(settings, "TR-SNAP-1")
    print("  ✓ 查单跨提交读取：状态与逐卷去向来自同一次提交")

    settings2 = make_settings(tmp / "list")
    init_db(settings2)
    svc.open_paper(settings2, "Q-001")
    svc.create_transfer(settings2, "TR-SNAP-2", ["Q-001", "Q-006"], "http://example.invalid")
    check_list_straddle(settings2, "TR-SNAP-2")
    print("  ✓ 列单跨提交读取：单据状态与明细一致")

    settings3 = make_settings(tmp / "slow", timeout=0.5)
    init_db(settings3)
    check_retry_then_old_timeout(settings3)
    print("  ✓ 重试先确认、旧请求后超时：按已记录决定答复，单据无 last_error")

    settings4 = make_settings(tmp / "unknown", timeout=0.5)
    init_db(settings4)
    check_unknown_stays_paused(settings4)
    print("  ✓ 原点仍未确认：回执未知，待转卷继续暂停开卷")

    print("CONSISTENCY_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
