#!/usr/bin/env python3
"""Check open-vs-transfer race invariants with real uvicorn processes."""

from __future__ import annotations

import http.client
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[1]


class SlowForwardProxy:
    """Transparent HTTP forwarder that pauses briefly before replying.

    The receiver commits immediately; the delayed reply widens the window in
    which another HTTP thread can read the order before the origin persists
    the decision, which is exactly the interval the snapshot check targets.
    """

    def __init__(self, target_port: int, port: int = 0, delay: float = 0.02) -> None:
        self.target_port = target_port
        self.port = port
        self.delay = delay
        self._server: ThreadingHTTPServer | None = None

    def __enter__(self) -> "SlowForwardProxy":
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args: Any) -> None:
                return

            def _handle(self) -> None:
                length = int(self.headers.get("content-length", "0"))
                body = self.rfile.read(length) if length else b""
                upstream = http.client.HTTPConnection("127.0.0.1", outer.target_port, timeout=10)
                headers = {
                    key: value
                    for key, value in self.headers.items()
                    if key.lower() not in {"host", "connection", "keep-alive", "transfer-encoding"}
                }
                headers["Host"] = f"127.0.0.1:{outer.target_port}"
                headers["Connection"] = "close"
                upstream.request(self.command, self.path, body=body, headers=headers)
                response = upstream.getresponse()
                data = response.read()
                status = response.status
                response_headers = response.getheaders()
                upstream.close()
                time.sleep(outer.delay)
                self.send_response(status)
                for key, value in response_headers:
                    if key.lower() in {"connection", "keep-alive", "transfer-encoding", "content-length"}:
                        continue
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = _handle
            do_POST = _handle

        self._server = ThreadingHTTPServer(("127.0.0.1", self.port), Handler)
        self.port = self._server.server_address[1]
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *_exc: Any) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()


def wait_health(url: str) -> None:
    deadline = time.time() + 40
    while time.time() < deadline:
        try:
            if httpx.get(f"{url}/health", timeout=1, trust_env=False).status_code == 200:
                return
        except Exception:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"not healthy: {url}")


def start(port: int, db: Path, site: str, prefix: str, count: int, quota: int) -> subprocess.Popen:
    log = db.with_suffix(".log").open("wb")
    env = os.environ.copy()
    env.update(
        {
            "SITE_ID": site,
            "DATABASE_PATH": str(db),
            "SEED_PREFIX": prefix,
            "SEED_COUNT": str(count),
            "MAX_UNSCORED": str(quota),
            "RECOVERY_ENABLED": "false",
            "PYTHONUNBUFFERED": "1",
        }
    )
    p = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(port)],
        cwd=ROOT,
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    wait_health(f"http://127.0.0.1:{port}")
    return p


def stop(p: subprocess.Popen) -> None:
    p.terminate()
    try:
        p.wait(timeout=10)
    except subprocess.TimeoutExpired:
        p.kill()


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="grading-race-"))
    pa = pb = None
    try:
        pa = start(18091, tmp / "a.db", "race-a", "C", 24, 1000)
        pb = start(18092, tmp / "b.db", "race-b", "D", 0, 1000)
        a = "http://127.0.0.1:18091"
        b = "http://127.0.0.1:18092"

        def race_one(i: int) -> tuple[str, int, dict, int, dict]:
            paper = f"C-{i:03d}"
            order = f"RACE-{i:03d}"

            def do_open() -> tuple[int, dict]:
                r = httpx.post(f"{a}/papers/{paper}/open", timeout=10, trust_env=False)
                return r.status_code, (r.json() if r.content else {})

            def do_transfer() -> tuple[int, dict]:
                r = httpx.post(
                    f"{a}/transfers",
                    json={"order_no": order, "paper_nos": [paper], "target_base_url": b},
                    timeout=10,
                    trust_env=False,
                )
                return r.status_code, (r.json() if r.content else {})

            with ThreadPoolExecutor(max_workers=2) as pool:
                fo = pool.submit(do_open)
                ft = pool.submit(do_transfer)
                open_code, open_body = fo.result()
                transfer_code, transfer_body = ft.result()
            return paper, open_code, open_body, transfer_code, transfer_body

        outcomes = []
        with ThreadPoolExecutor(max_workers=6) as pool:
            outcomes = list(pool.map(race_one, range(1, 25)))

        accepted = 0
        kept = 0
        for paper, oc, ob, tc, tb in outcomes:
            if oc == 200 and tc == 200 and tb.get("status") == "completed_locally":
                assert tb["kept_at_origin_paper_nos"] == [paper], tb
                kept += 1
            elif oc == 409 and tc == 200 and tb.get("decision") == "accepted":
                assert tb["transferred_paper_nos"] == [paper], tb
                accepted += 1
            else:
                raise AssertionError(f"inconsistent race outcome {paper}: open={oc} {ob}; transfer={tc} {tb}")

        r = httpx.get(f"{b}/papers?limit=1000", timeout=5, trust_env=False)
        b_papers = r.json()["papers"]
        assert len(b_papers) == accepted, (len(b_papers), accepted)

        r = httpx.get(f"{a}/papers?limit=1000", timeout=5, trust_env=False)
        a_papers = {p["paper_no"]: p["status"] for p in r.json()["papers"]}
        for paper, _oc, _ob, _tc, tb in outcomes:
            if tb.get("decision") == "accepted":
                assert a_papers[paper] == "transferred_out"
            else:
                assert a_papers[paper] == "open"

        # Every order read must present one committed result: status, paper
        # lists, and per-paper dispositions all agree, whether read singly or
        # in a listing while other requests keep settling orders.  Each active
        # batch gets a slow receiver proxy, so listings overlap the moment the
        # order flips from pending to accepted.
        inconsistent: list[str] = []

        def check_order(order: dict) -> None:
            items = {item["paper_no"]: item["disposition"] for item in order["items"]}
            status = order["status"]
            if status == "accepted":
                expected = [no for no in items if items[no] == "transferred"]
                if order["transferred_paper_nos"] != expected:
                    inconsistent.append(f"{order['order_no']}: accepted lists disagree with items")
                if order["paused_paper_nos"]:
                    inconsistent.append(f"{order['order_no']}: accepted still shows paused papers")
            elif status == "pending_receiver":
                if any(disposition == "transferred" for disposition in items.values()):
                    inconsistent.append(f"{order['order_no']}: pending order has an already-transferred item")
                if order["transferred_paper_nos"]:
                    inconsistent.append(f"{order['order_no']}: pending order lists transferred papers")
            elif status == "completed_locally":
                if any(disposition == "transferred" for disposition in items.values()):
                    inconsistent.append(f"{order['order_no']}: local order has transferred items")

        # Fresh origin/receiver pair whose proxy holds each receipt briefly.
        race_tmp = Path(tempfile.mkdtemp(prefix="grading-race-snapshot-"))
        ra = start(18093, race_tmp / "ra.db", "race-a2", "F", 4, 1000)
        rb = start(18094, race_tmp / "rb.db", "race-b2", "G", 0, 1000)
        processes = [ra, rb]
        reads = 0
        try:
            ra_url = "http://127.0.0.1:18093"
            with SlowForwardProxy(target_port=18094, delay=0.02) as slow:
                proxy_url = f"http://127.0.0.1:{slow.port}"

                def writer(idx: int) -> httpx.Response:
                    response = httpx.post(
                        f"{ra_url}/transfers",
                        json={
                            "order_no": f"SNAP-{idx:03d}",
                            "paper_nos": [f"F-{idx:03d}"],
                            "target_base_url": proxy_url,
                        },
                        timeout=30,
                        trust_env=False,
                    )
                    if response.status_code == 200:
                        check_order(response.json())
                    return response

                def listing_reader() -> int:
                    count = 0
                    for _ in range(60):
                        for order in httpx.get(f"{ra_url}/transfers", timeout=10, trust_env=False).json()["transfers"]:
                            check_order(order)
                            count += 1
                        for order in (
                            httpx.get(f"{ra_url}/transfers?status=pending_receiver", timeout=10, trust_env=False).json()["transfers"]
                            + httpx.get(f"{ra_url}/transfers?status=accepted", timeout=10, trust_env=False).json()["transfers"]
                        ):
                            check_order(order)
                            count += 1
                    return count

                with ThreadPoolExecutor(max_workers=10) as pool:
                    reader_futures = [pool.submit(listing_reader) for _ in range(3)]
                    writer_futures = [pool.submit(writer, idx) for idx in range(1, 5)]
                    reads = sum(future.result() for future in reader_futures)
                    for future in writer_futures:
                        assert future.result().status_code == 200
        finally:
            for process in processes:
                stop(process)

        assert not inconsistent, inconsistent[:5]

        print(f"RACE_OK: {kept} opened-and-kept, {accepted} transferred; no inconsistent outcome")
        print(f"SNAPSHOT_OK: {reads} order reads during concurrent transfers, all status/item snapshots consistent")
        return 0
    finally:
        if pa:
            stop(pa)
        if pb:
            stop(pb)


if __name__ == "__main__":
    raise SystemExit(main())
