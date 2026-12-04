#!/usr/bin/env python3
"""Deterministic end-to-end self-check for the gateway metrics service.

Runs the *real* FastAPI app (routing, Pydantic validation, response models,
error mapping) through Starlette's TestClient, with a injected fake clock so
that minute expiry can be exercised instantly instead of waiting five wall
clock minutes.

Coverage:
  1. health / clock / docs / openapi
  2. window acceptance: current + previous 4 accepted (late records too),
     older / future rejected with OUT_OF_WINDOW; payload validation
  3. the core scenario from the task: K + priority list, regular top-ups,
     the sum invariant (items + other == totals, per minute too)
  4. simultaneous K + list change: a promoted customer keeps their original
     minute buckets; a squeezed-out customer's counts merge into ``other``
     with original minutes intact
  5. invalid configs are rejected atomically (old policy stays in force)
  6. old buckets expire by their original minute (advance fake clock)
  7. randomized repartition churn keeps the reconciliation invariant
  8. thread concurrency against the store while ingesting / reconfiguring /
     querying
  9. demo seed + admin reset

Exit code 0 iff every check passes.
"""

from __future__ import annotations

import os
import random
import sys
import threading
import time
import traceback

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from fastapi.testclient import TestClient  # noqa: E402

from app.main import create_app  # noqa: E402
from app.store import MinuteStore  # noqa: E402

PASS = 0
FAIL = 0
FAILURES: list[str] = []


def check(name: str, fn) -> None:
    global PASS, FAIL
    try:
        fn()
    except Exception as exc:  # noqa: BLE001
        FAIL += 1
        FAILURES.append(name)
        print(f"  [FAIL] {name}: {exc!r}")
        traceback.print_exc(limit=2)
    else:
        PASS += 1
        print(f"  [PASS] {name}")


def assert_eq(actual, expected, label: str = "") -> None:
    if actual != expected:
        raise AssertionError(f"{label}: expected {expected!r}, got {actual!r}")


def assert_true(value, label: str = "") -> None:
    if not value:
        raise AssertionError(f"expected truthy: {label}")


class FakeClock:
    def __init__(self, t: int):
        self.t = t

    def __call__(self) -> int:
        return self.t

    def advance(self, delta: int) -> None:
        self.t += delta


def main() -> int:
    clock = FakeClock(10_000_000)
    app = create_app(clock_minute=clock, default_k=5)
    client = TestClient(app)

    def post_record(route, customer, code, minute, expected_status=202):
        resp = client.post(
            "/v1/records",
            json={"route": route, "customer": customer, "status_code": code, "minute": minute},
        )
        assert_eq(resp.status_code, expected_status, f"POST record {route}/{customer} m={minute}")
        return resp.json() if resp.content else {}

    def put_config(route, k, priority, expected_status=200, path=True):
        url = f"/v1/routes/{route}/config" if path else "/v1/config"
        body = {"k": k, "priority_customers": priority}
        if not path:
            body = {"route": route, **body}
        resp = client.put(url, json=body)
        assert_eq(resp.status_code, expected_status, f"PUT config {route} k={k} p={priority}")
        return resp.json() if resp.content else {}

    def stats(route, as_of=None):
        url = f"/v1/routes/{route}/stats"
        if as_of is not None:
            url += f"?at_minute={as_of}"
        resp = client.get(url)
        assert_eq(resp.status_code, 200, f"GET stats {route}")
        return resp.json()

    def assert_reconciled(s, label):
        rec = s["reconciliation"]
        assert_true(rec["match"], f"{label}: reconciliation not matched: {rec}")
        assert_eq(rec["listed_requests"] + rec["other_requests"], rec["total_requests"],
                  f"{label}: request partition sum")
        assert_eq(rec["listed_errors_5xx"] + rec["other_errors_5xx"], rec["total_errors_5xx"],
                  f"{label}: 5xx partition sum")
        # Per-minute partition must equal the route minute series.
        by_minute = {p["minute"]: p for p in s["minute_series"]}
        other_by = {p["minute"]: p for p in s["other"]["minute_series"]}
        for m, route_point in by_minute.items():
            listed_r = sum(
                next(p["requests"] for p in c["minute_series"] if p["minute"] == m)
                for c in s["customers"]
            )
            listed_e = sum(
                next(p["errors_5xx"] for p in c["minute_series"] if p["minute"] == m)
                for c in s["customers"]
            )
            assert_eq(listed_r + other_by[m]["requests"], route_point["requests"],
                      f"{label}: minute {m} requests partition")
            assert_eq(listed_e + other_by[m]["errors_5xx"], route_point["errors_5xx"],
                      f"{label}: minute {m} 5xx partition")
        assert_eq(s["totals"]["requests"], s["total_requests"], f"{label}: totals alias")
        assert_eq(s["totals"]["errors_5xx"], s["total_errors_5xx"], f"{label}: totals alias5")

    print("== 1. meta / docs / openapi ==")

    def t_health():
        r = client.get("/healthz")
        assert_eq(r.status_code, 200)
        assert_eq(r.json()["now_minute"], 10_000_000)

    def t_docs():
        r = client.get("/docs")
        assert_eq(r.status_code, 200)
        assert_true("swagger" in r.text.lower(), "/docs should be Swagger UI")
        r2 = client.get("/openapi.json")
        assert_eq(r2.status_code, 200)
        paths = set(r2.json()["paths"])
        for expected in ["/v1/records", "/v1/routes/{route}/stats",
                        "/v1/routes/{route}/config", "/v1/stats", "/v1/config"]:
            assert_true(expected in paths, f"openapi missing {expected}")
        root = client.get("/", follow_redirects=False)
        assert_eq(root.status_code, 307)
        assert_eq(root.headers["location"], "/docs")

    check("healthz reports injected clock", t_health)
    check("/docs, /openapi.json and / redirect", t_docs)

    print("== 2. window admission / rejection ==")

    def t_window():
        cur = 10_000_000
        post_record("win", "c1", 200, cur)                 # current bucket
        post_record("win", "c1", 500, cur - 4)             # oldest included bucket
        # late record inside the window
        post_record("win", "c1", 503, cur - 3)
        r_old = client.post("/v1/records", json={
            "route": "win", "customer": "c1", "status_code": 200, "minute": cur - 5})
        assert_eq(r_old.status_code, 422)
        assert_eq(r_old.json()["detail"]["code"], "OUT_OF_WINDOW")
        r_future = client.post("/v1/records", json={
            "route": "win", "customer": "c1", "status_code": 200, "minute": cur + 1})
        assert_eq(r_future.status_code, 422)
        assert_eq(r_future.json()["detail"]["code"], "OUT_OF_WINDOW")
        # ISO-8601 minute accepted and normalized
        iso = "2026-12-04T06:05:00Z"
        from app.timeutil import parse_minute
        m_iso = parse_minute(iso)
        # m_iso is far from fake clock -> would be rejected by window; use as_of style:
        # instead verify parser directly and post with the fake-clock-relative ISO.
        import datetime as dt
        iso_rel = dt.datetime.fromtimestamp(clock.t * 60, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        ack = post_record("win-iso", "c2", 200, iso_rel)
        assert_eq(ack["minute"], clock.t)
        # payload validation
        bad = client.post("/v1/records", json={"route": "x", "customer": "y",
                                                "status_code": 700, "minute": cur})
        assert_eq(bad.status_code, 422)
        missing = client.post("/v1/records", json={"route": "x", "customer": "y", "status_code": 200})
        assert_eq(missing.status_code, 422)
        empty_name = client.post("/v1/records", json={"route": " x ", "customer": "  ",
                                                       "status_code": 200, "minute": cur})
        assert_eq(empty_name.status_code, 422)
        # clock endpoint describes the window
        c = client.get("/v1/clock").json()
        assert_eq((c["window_from_minute"], c["window_to_minute"]), (cur - 4, cur))

    check("window boundaries, late records, validation", t_window)

    print("== 3. core partition scenario ==")
    CUR = 10_000_000
    ROUTE = "switch-demo"

    # customer -> {offset: (requests, errors_5xx)}
    SCENARIO = {
        "vip-a": {4: (2, 0), 3: (3, 1), 2: (4, 0), 1: (5, 2), 0: (6, 1)},   # 20 / 4
        "reg-top": {0: (10, 1)},                                              # 10 / 1
        "reg-mid": {1: (8, 0)},                                                # 8 / 0
        "reg-low": {2: (3, 3)},                                                # 3 / 3
        "other-x": {3: (5, 2)},                                                # 5 / 2
        "other-y": {0: (2, 0)},                                                # 2 / 0
    }

    def seed_scenario():
        for customer, offsets in SCENARIO.items():
            for offset, (req_n, err_n) in offsets.items():
                m = CUR - offset
                for _ in range(req_n - err_n):
                    post_record(ROUTE, customer, 200, m)
                for _ in range(err_n):
                    post_record(ROUTE, customer, 503, m)

    def t_initial_config():
        seed_scenario()
        put_config(ROUTE, 2, ["vip-a"])  # 1 priority -> 1 regular slot

    def t_initial_query():
        s = stats(ROUTE)
        assert_reconciled(s, "initial")
        assert_eq(s["totals"], {"requests": 48, "errors_5xx": 10}, "route totals")
        names = [(c["customer"], c["tier"]) for c in s["customers"]]
        assert_eq(names, [("vip-a", "priority"), ("reg-top", "regular")], "listed order")
        vip = s["customers"][0]
        assert_eq((vip["requests"], vip["errors_5xx"]), (20, 4), "vip totals")
        assert_eq([(p["minute"], p["requests"], p["errors_5xx"]) for p in vip["minute_series"]],
                  [(CUR - 4, 2, 0), (CUR - 3, 3, 1), (CUR - 2, 4, 0),
                   (CUR - 1, 5, 2), (CUR, 6, 1)], "vip minute series")
        o = s["other"]
        assert_eq((o["requests"], o["errors_5xx"]), (18, 5), "other totals")
        assert_eq([(p["minute"], p["requests"], p["errors_5xx"]) for p in o["minute_series"]],
                  [(CUR - 4, 0, 0), (CUR - 3, 5, 2), (CUR - 2, 3, 3),
                   (CUR - 1, 8, 0), (CUR, 2, 0)], "other minute series")
        # route-level per-minute series answers the headline query
        assert_eq([(p["minute"], p["requests"], p["errors_5xx"]) for p in s["minute_series"]],
                  [(CUR - 4, 2, 0), (CUR - 3, 8, 3), (CUR - 2, 7, 3),
                   (CUR - 1, 13, 2), (CUR, 18, 2)], "route minute series")
        # config view
        assert_eq(s["config"]["k"], 2)
        assert_eq(s["config"]["priority_customers"], ["vip-a"])
        assert_eq(s["config"]["regular_slots"], 1)

    check("seed scenario with K=2, 1 priority leaves 1 regular slot", t_initial_config)
    check("initial partition, per-minute series and sums", t_initial_query)

    print("== 4. simultaneous K + list change ==")

    def t_promote():
        put_config(ROUTE, 3, ["vip-a", "reg-mid"])  # 2 priority -> 1 slot -> reg-top
        s = stats(ROUTE)
        assert_reconciled(s, "promote")
        names = [(c["customer"], c["tier"]) for c in s["customers"]]
        assert_eq(names, [("vip-a", "priority"), ("reg-mid", "priority"), ("reg-top", "regular")],
                  "new listing")
        mid = next(c for c in s["customers"] if c["customer"] == "reg-mid")
        assert_eq((mid["requests"], mid["errors_5xx"]), (8, 0), "promoted keeps totals")
        assert_eq([p for p in mid["minute_series"] if p["requests"]],
                  [{"minute": CUR - 1, "requests": 8, "errors_5xx": 0}],
                  "promoted keeps original minute")
        o = s["other"]
        assert_eq((o["requests"], o["errors_5xx"]), (10, 5), "other after promote")
        assert_eq([(p["minute"], p["requests"], p["errors_5xx"]) for p in o["minute_series"]],
                  [(CUR - 4, 0, 0), (CUR - 3, 5, 2), (CUR - 2, 3, 3),
                   (CUR - 1, 0, 0), (CUR, 2, 0)], "other after promote minutes")

    def t_squeeze():
        # K shrinks to 1 and the priority list is replaced entirely:
        # every previously-listed customer except reg-low is squeezed into other.
        put_config(ROUTE, 1, ["reg-low"])
        s = stats(ROUTE)
        assert_reconciled(s, "squeeze")
        assert_eq([c["customer"] for c in s["customers"]], ["reg-low"], "only new priority listed")
        low = s["customers"][0]
        assert_eq((low["requests"], low["errors_5xx"]), (3, 3))
        o = s["other"]
        assert_eq((o["requests"], o["errors_5xx"]), (45, 7), "squeezed other totals")
        # Exact original-minute merge: vip-a (2/0,3/1,4/0,5/2,6/1) + reg-top (10/1@cur)
        # + reg-mid (8/0@cur-1) + other-x (5/2@cur-3) + other-y (2/0@cur)
        assert_eq([(p["minute"], p["requests"], p["errors_5xx"]) for p in o["minute_series"]],
                  [(CUR - 4, 2, 0),
                   (CUR - 3, 8, 3),   # vip 3/1 + other-x 5/2
                   (CUR - 2, 4, 0),   # vip 4/0 (reg-low's 3/3 is listed)
                   (CUR - 1, 13, 2),  # vip 5/2 + reg-mid 8/0
                   (CUR, 18, 2)],     # vip 6/1 + reg-top 10/1 + other-y 2/0
                  "merged other keeps original minutes")

    def t_bad_config_atomic():
        def assert_rejected(resp, needle=None):
            assert_eq(resp.status_code, 422, f"expected 422, got {resp.status_code} {resp.text}")
            body = resp.json()
            detail = body.get("detail")
            if isinstance(detail, dict):
                assert_eq(detail.get("code"), "BAD_CONFIG")
                text = detail.get("message", "")
            else:
                # FastAPI/Pydantic standard validation-error list.
                assert_true(isinstance(detail, list) and detail, "422 detail should be errors")
                text = " ".join(str(e.get("msg", "")) for e in detail)
            if needle:
                assert_true(needle in text, f"error text {text!r} missing {needle!r}")

        r = client.put(f"/v1/routes/{ROUTE}/config", json={"k": 1, "priority_customers": ["a", "b"]})
        assert_rejected(r, "but k=1")
        r2 = client.put(f"/v1/routes/{ROUTE}/config",
                        json={"k": 3, "priority_customers": ["dup", "dup"]})
        assert_rejected(r2)
        r3 = client.put(f"/v1/routes/{ROUTE}/config", json={"k": -1, "priority_customers": []})
        assert_rejected(r3)
        # Store-level validation is the authoritative guard as well.
        store = app.state.store
        try:
            store.update_config("store-only", 1, ["x", "y"])
            raise AssertionError("store must reject priority longer than K")
        except Exception as exc:  # noqa: BLE001
            assert_true("at most K" in str(exc) or "K=" in str(exc), str(exc))
        # Body-keyed endpoint with a slash in the route name
        r4 = client.put("/v1/config", json={"route": "api/orders", "k": 0,
                                            "priority_customers": []})
        assert_eq(r4.status_code, 200)
        assert_eq(r4.json()["config"]["k"], 0)
        # Old policy for ROUTE untouched by failed writes
        cfg = client.get(f"/v1/routes/{ROUTE}/config").json()["config"]
        assert_eq((cfg["k"], cfg["priority_customers"]), (1, ["reg-low"]), "atomic old config")
        # Query alias endpoint with encoded slash route
        post_record("api/orders", "z", 200, CUR)
        q = client.get("/v1/stats", params={"route": "api/orders"})
        assert_eq(q.status_code, 200)
        assert_eq(q.json()["totals"]["requests"], 1)

    check("promote list+K: promoted rows retain minute buckets", t_promote)
    check("shrink/replace list: squeezed counts merge into other by original minute", t_squeeze)
    check("invalid config rejected atomically; body/query route aliases", t_bad_config_atomic)

    print("== 5. expiry by original minute ==")

    def t_expiry_boundary():
        # Advance 4 minutes: window [CUR, CUR+4]; the CUR bucket is still in.
        clock.advance(4)  # now = CUR + 4
        s = stats(ROUTE)
        assert_reconciled(s, "expiry-boundary")
        assert_eq(s["window"]["from_minute"], CUR)
        assert_eq(s["window"]["to_minute"], CUR + 4)
        # Only the CUR bucket survives for this route's data.
        assert_eq([(p["minute"], p["requests"], p["errors_5xx"]) for p in s["minute_series"]
                   if p["requests"] or p["errors_5xx"]],
                  [(CUR, 18, 2)], "only CUR bucket remains at +4")
        assert_eq(s["totals"], {"requests": 18, "errors_5xx": 2}, "surviving totals")
        # reg-low's only bucket (CUR-2) expired -> its row is zero but still listed.
        low = next(c for c in s["customers"] if c["customer"] == "reg-low")
        assert_eq((low["requests"], low["errors_5xx"]), (0, 0), "expired priority row zeroed")

    def t_expiry_gone():
        clock.advance(1)  # now = CUR + 5 -> window [CUR+1, CUR+5]; CUR bucket drops
        s = stats(ROUTE)
        assert_reconciled(s, "expiry-gone")
        assert_eq(s["totals"], {"requests": 0, "errors_5xx": 0}, "all old counts expired")
        assert_true(all(p["requests"] == 0 and p["errors_5xx"] == 0 for p in s["minute_series"]))
        assert_eq(s["other"]["requests"], 0)
        # A late record for the new window is accepted; one too old is rejected.
        ack = post_record(ROUTE, "late-new", 500, CUR + 2)  # now-3
        assert_eq(ack["minute"], CUR + 2)
        r = client.post("/v1/records", json={"route": ROUTE, "customer": "late-old",
                                             "status_code": 200, "minute": CUR})
        assert_eq(r.status_code, 422, "CUR bucket is outside [CUR+1,CUR+5]")
        s2 = stats(ROUTE)
        assert_eq(s2["totals"], {"requests": 1, "errors_5xx": 1}, "late within window counted")
        assert_reconciled(s2, "after-late")

    check("at +4 the oldest bucket CUR is still visible", t_expiry_boundary)
    check("at +5 original-minute buckets expire; late-in-window accepted", t_expiry_gone)

    print("== 6. randomized repartition invariant ==")

    def t_random():
        rnd = random.Random(20261204)
        rclock = FakeClock(5_000_000)
        rapp = create_app(clock_minute=rclock, default_k=3)
        rc = TestClient(rapp)
        route = "random-route"
        customers = [f"cust-{i}" for i in range(12)]
        for step in range(40):
            now = rclock.t
            for _ in range(rnd.randint(1, 25)):
                cust = rnd.choice(customers)
                m = now - rnd.randint(0, 4)
                code = rnd.choice([200, 200, 200, 201, 404, 500, 502, 503])
                rr = rc.post("/v1/records", json={"route": route, "customer": cust,
                                                  "status_code": code, "minute": m})
                assert_eq(rr.status_code, 202)
            if step % 3 == 0:
                k = rnd.randint(0, 5)
                prio = rnd.sample(customers, rnd.randint(0, min(k, 4)))
                rr = rc.put(f"/v1/routes/{route}/config", json={"k": k, "priority_customers": prio})
                assert_eq(rr.status_code, 200)
            if step % 2 == 0:
                s = rc.get(f"/v1/routes/{route}/stats").json()
                assert_reconciled(s, f"random step {step}")
            if step == 20:
                rclock.advance(3)
            if step == 30:
                rclock.advance(3)
        # Final exhaustive check across explicit as_of horizons.
        for delta in range(0, 8):
            s = rc.get(f"/v1/routes/{route}/stats?at_minute={rclock.t - delta}").json()
            assert_reconciled(s, f"random as_of -{delta}")

    check("300+ random records and config churn always reconcile", t_random)

    print("== 7. store-level thread concurrency ==")

    def t_threads():
        store = MinuteStore(clock_minute=lambda: 7_000_000, default_k=4)
        errors: list[BaseException] = []

        def ingest_worker(wid):
            try:
                for i in range(300):
                    store.ingest(f"r{wid % 3}", f"c{wid}-{i % 20}",
                                500 if i % 7 == 0 else 200, 7_000_000 - (i % 5))
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        def config_worker():
            try:
                for i in range(100):
                    store.update_config("r0", 1 + i % 4, [f"p{i % 3}"] if i % 2 else [])
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        def query_worker():
            try:
                for _ in range(200):
                    for r in ["r0", "r1", "r2"]:
                        q = store.query(r)
                        rec = q["reconciliation"]
                        if not rec["match"]:
                            raise AssertionError(f"concurrency mismatch {r}: {rec}")
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=ingest_worker, args=(w,)) for w in range(8)]
        threads += [threading.Thread(target=config_worker), threading.Thread(target=query_worker)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
            assert_true(not t.is_alive(), "worker thread hung")
        assert_eq(errors, [], f"thread errors: {errors[:3]}")
        for r in ["r0", "r1", "r2"]:
            assert_true(store.query(r)["reconciliation"]["match"], f"final reconcile {r}")

    check("8 ingest threads + config + query threads stay consistent", t_threads)

    print("== 8. demo seed and reset ==")

    def t_demo():
        r = client.post("/v1/demo/seed")
        assert_eq(r.status_code, 200, r.text)
        body = r.json()
        assert_eq(body["ok"], True)
        assert_true(body["seeded_records"] > 0)
        for route_summary in body["routes"]:
            assert_true(route_summary["reconciliation_match"], route_summary)
        s = stats("order-api")
        assert_reconciled(s, "demo order-api")
        assert_eq(s["config"]["k"], 3)
        assert_eq(s["config"]["priority_customers"], ["vip-troubleshoot"])
        assert_eq([c["customer"] for c in s["customers"]],
                  ["vip-troubleshoot", "regular-alpha", "regular-beta"])
        # K=3 with 1 priority -> 2 regular slots: alpha(10), beta(8) listed;
        # gamma(3) + bulk-other-1(5) + bulk-other-2(2) share "other" = 10.
        assert_eq(s["other"]["requests"], 10)
        rl = client.get("/v1/routes")
        assert_eq(rl.status_code, 200)
        assert_true(rl.json()["count"] >= 2)
        rr = client.post("/v1/admin/reset")
        assert_eq(rr.status_code, 200)
        assert_eq(client.get("/v1/routes").json()["count"], 0)

    check("demo seed produces a reconciled scenario; reset clears", t_demo)

    print("== 9. GET /v1/routes point-in-time overview ==")

    def t_overview_visibility_and_window():
        # Fresh, isolated app so the assertions below are exact.
        oclock = FakeClock(20_000_000)
        oapp = create_app(clock_minute=oclock, default_k=5)
        oc = TestClient(oapp)
        cur = oclock.t

        # An explicitly configured route with NO traffic at all must be listed.
        r = oc.put("/v1/routes/quiet-configured/config",
                   json={"k": 2, "priority_customers": ["watch-customer"]})
        assert_eq(r.status_code, 200)
        # A route whose only data sits outside the current 5-minute window
        # (it expired) must NOT be listed unless explicitly configured.
        for _ in range(3):
            post = oc.post("/v1/records", json={"route": "expired-only", "customer": "c",
                                                 "status_code": 200, "minute": cur - 5})
            assert_eq(post.status_code, 422, "minute outside window must be rejected")
        # Seed it directly into the store with an older clock-independent cell
        # by temporarily writing an out-of-window bucket through the store API
        # is impossible; instead ingest in-window then advance the clock.
        for _ in range(4):
            post = oc.post("/v1/records", json={"route": "expired-only", "customer": "c",
                                                 "status_code": 500, "minute": cur - 4})
            assert_eq(post.status_code, 202)
        # A normal in-window traffic route (no explicit config) must be listed.
        for _ in range(2):
            post = oc.post("/v1/records", json={"route": "busy-route", "customer": "c1",
                                                 "status_code": 200, "minute": cur})
            assert_eq(post.status_code, 202)

        body = oc.get("/v1/routes").json()
        names = [row["route"] for row in body["routes"]]
        assert_eq(sorted(names), ["busy-route", "expired-only", "quiet-configured"],
                  "before rollover all three routes visible")
        # Response annotates the exact five-minute window used by every row.
        assert_eq(body["window"]["from_minute"], cur - 4, "window from")
        assert_eq(body["window"]["to_minute"], cur, "window to")
        assert_eq(body["window"]["as_of_minute"], cur, "window as_of")
        assert_eq(body["window"]["bucket_count"], 5, "five buckets")
        assert_eq(body["window"]["minutes"], list(range(cur - 4, cur + 1)), "window minutes")
        # Existing per-row fields are preserved.
        by_name = {row["route"]: row for row in body["routes"]}
        quiet = by_name["quiet-configured"]
        assert_eq(quiet["totals"], {"requests": 0, "errors_5xx": 0}, "zero-traffic configured row")
        assert_eq(quiet["config"]["source"], "explicit", "explicit config surfaced")
        assert_eq(quiet["config"]["priority_customers"], ["watch-customer"])
        assert_eq(quiet["reconciliation"], {"match": True}, "reconciliation flag preserved")
        busy = by_name["busy-route"]
        assert_eq(busy["totals"], {"requests": 2, "errors_5xx": 0}, "in-window totals")
        assert_eq(busy["config"]["source"], "default", "default config for unconfigured route")
        exp = by_name["expired-only"]
        assert_eq(exp["totals"], {"requests": 4, "errors_5xx": 4}, "boundary bucket still in window")

        # Advance five minutes: expired-only's cells leave the window and the
        # route has no explicit config, so it drops out. The configured route
        # stays listed with zeros; busy-route's data also expired so it drops.
        oclock.advance(5)
        body2 = oc.get("/v1/routes").json()
        names2 = [row["route"] for row in body2["routes"]]
        assert_eq(names2, ["quiet-configured"],
                  f"after expiry only explicitly configured routes remain, got {names2}")
        assert_eq(body2["window"]["from_minute"], cur + 1, "new window from")
        assert_eq(body2["window"]["to_minute"], cur + 5, "new window to")
        only = body2["routes"][0]
        assert_eq(only["totals"], {"requests": 0, "errors_5xx": 0}, "configured row zeroed")
        assert_eq(only["config"]["source"], "explicit")

        # at_minute replay on the overview uses the requested read horizon.
        replay = oc.get(f"/v1/routes?at_minute={cur}").json()
        assert_eq(replay["window"]["as_of_minute"], cur, "replay as_of")
        assert_eq(sorted(row["route"] for row in replay["routes"]),
                  ["busy-route", "expired-only", "quiet-configured"], "replay visibility")

    def t_overview_one_window_across_minute_roll():
        # Clock that returns T on its first call of a request and T+1 on every
        # later call. The old implementation read the clock once for the route
        # set and again per route, so rows landed in different windows; the
        # snapshot implementation must pin every row to the first reading.
        base = 30_000_000

        class FlipClock:
            def __init__(self):
                self.calls = 0

            def __call__(self):
                v = base if self.calls == 0 else base + 1
                self.calls += 1
                return v

        fclock = FlipClock()
        fapp = create_app(clock_minute=fclock, default_k=5)
        fc = TestClient(fapp)
        for route, minute, n in [("r-a", base, 5), ("r-b", base - 1, 7), ("r-c", base, 3)]:
            for _ in range(n):
                resp = fc.post("/v1/records", json={"route": route, "customer": "c",
                                                     "status_code": 200, "minute": minute})
                assert_eq(resp.status_code, 202)
        fclock.calls = 0  # arm the flip for the overview request
        body = fc.get("/v1/routes").json()
        # Every row must be built on the window pinned at the first clock read.
        assert_eq(body["window"]["as_of_minute"], base, "overview pins first clock reading")
        assert_eq(body["window"]["from_minute"], base - 4)
        assert_eq(body["window"]["to_minute"], base)
        totals = {row["route"]: row["totals"]["requests"] for row in body["routes"]}
        assert_eq(totals, {"r-a": 5, "r-b": 7, "r-c": 3},
                  "all rows counted against the same pinned window")
        # The matching single-route query with the same horizon agrees exactly.
        for route, n in totals.items():
            st = fc.get(f"/v1/routes/{route}/stats", params={"at_minute": base}).json()
            assert_eq(st["total_requests"], n, f"overview row matches stats for {route}")
            assert_eq(st["window"]["as_of_minute"], base)

    def t_overview_snapshot_survives_reset():
        # Gate the store so the reset fires while overview aggregation is in
        # flight (after the snapshot was taken, before building finishes).
        gate = threading.Event()
        sclock = FakeClock(40_000_000)
        sapp = create_app(clock_minute=sclock, default_k=5)
        store = sapp.state.store
        cur = sclock.t
        sc = TestClient(sapp)
        for route, n in [("hot-a", 6), ("hot-b", 4)]:
            store.update_config(route, 1, [])
            for i in range(n):
                store.ingest(route, f"c{i}", 200, cur - (i % 5))

        original_build = store._build_query

        def gated_build(route, *args, **kwargs):
            if route == "hot-a":
                gate.set()  # allow the reset thread to run mid-aggregation
                time.sleep(0.15)
            return original_build(route, *args, **kwargs)

        store._build_query = gated_build  # type: ignore[method-assign]
        errors: list[BaseException] = []

        def reset_worker():
            try:
                assert gate.wait(timeout=5)
                store.reset()  # clear everything while hot-b is still pending
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        t = threading.Thread(target=reset_worker)
        t.start()
        body = sc.get("/v1/routes").json()
        t.join(timeout=10)
        assert_true(not t.is_alive(), "reset worker hung")
        assert_eq(errors, [], f"reset worker errors: {errors}")
        # The response is a coherent pre-reset snapshot: both routes present,
        # full counts, every row reconciled -- never a half-cleared blend.
        rows = {row["route"]: row for row in body["routes"]}
        assert_eq(sorted(rows), ["hot-a", "hot-b"], "snapshot keeps pre-reset route set")
        assert_eq(rows["hot-a"]["totals"]["requests"], 6, "pre-reset hot-a count preserved")
        assert_eq(rows["hot-b"]["totals"]["requests"], 4, "pre-reset hot-b count preserved")
        assert_true(all(row["reconciliation"]["match"] for row in body["routes"]),
                    "all snapshot rows reconcile despite concurrent reset")
        # A later overview reflects the post-reset world: nothing remains
        # (the explicit configs were cleared by reset as well).
        after = sc.get("/v1/routes").json()
        assert_eq(after["count"], 0, "post-reset overview is empty")
        assert_eq(after["routes"], [])

    def t_overview_aggregation_does_not_block_ingest():
        # While a large route is being aggregated outside the lock, ingests for
        # a *different* route must keep completing. A stall inside _build_query
        # therefore must not delay a concurrent ingest beyond the sleep itself.
        aclock = FakeClock(50_000_000)
        aapp = create_app(clock_minute=aclock, default_k=5)
        astore = aapp.state.store
        cur = aclock.t
        # Make "big-route" expensive to aggregate: many customers.
        for i in range(400):
            astore.ingest("big-route", f"cust-{i}", 200, cur - (i % 5))
        original_build = astore._build_query
        entered = threading.Event()

        def slow_build(route, *args, **kwargs):
            if route == "big-route":
                entered.set()
                time.sleep(0.4)
            return original_build(route, *args, **kwargs)

        astore._build_query = slow_build  # type: ignore[method-assign]
        ingest_errors: list[str] = []

        def overview_call():
            try:
                astore.overview()
            except BaseException as exc:  # noqa: BLE001
                ingest_errors.append(f"overview: {exc!r}")

        worker = threading.Thread(target=overview_call)
        worker.start()
        assert_true(entered.wait(timeout=5), "overview never entered aggregation")
        # Aggregation is now in progress and off the lock: ingest must not block.
        t0 = time.monotonic()
        ack = astore.ingest("other-route", "live-customer", 503, cur)
        waited = time.monotonic() - t0
        worker.join(timeout=10)
        assert_true(not worker.is_alive(), "overview worker hung")
        assert_eq(ingest_errors, [], f"overview errors: {ingest_errors}")
        assert_true(waited < 0.25,
                    f"ingest blocked for {waited:.3f}s while big route was aggregating")
        assert_eq(ack["accepted"], 1)
        # The concurrent ingest lands in a subsequent overview for other-route.
        follow = astore.overview()
        other = next(r for r in follow["routes"] if r["route"] == "other-route")
        assert_eq((other["totals"]["requests"], other["totals"]["errors_5xx"]), (1, 1),
                  "other-route ingest accepted during big-route aggregation")

    check("overview: explicit routes always listed, others only with window traffic",
          t_overview_visibility_and_window)
    check("overview: one shared 5-minute window across a minute rollover",
          t_overview_one_window_across_minute_roll)
    check("overview: point-in-time snapshot stays coherent when data is reset",
          t_overview_snapshot_survives_reset)
    check("overview: aggregating a big route does not block other-route ingests",
          t_overview_aggregation_does_not_block_ingest)

    print(f"\nSELFCHECK RESULT: {PASS} passed, {FAIL} failed")
    if FAIL:
        print("Failed checks:", ", ".join(FAILURES))
        print("SELFCHECK_FAIL")
        return 1
    print("SELFCHECK_PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
