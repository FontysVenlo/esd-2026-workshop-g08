"""Level content and automatic checks."""
from __future__ import annotations

import asyncio
import json
import random
import re
import statistics
import sys
import time
from pathlib import Path

import httpx

from .bus import bus
from .runtime import IDLE_TTL, now_ms

GATEWAY = "http://127.0.0.1:7071"
SOLUTIONS = Path(__file__).resolve().parent.parent / "solutions"
DROP_TICKETS = 100
DROP_BUDGET_GBS = 80.0
DROP_FANS = 260
SEATS_P95_MS = 100

# ---------------------------------------------------------------- content
LEVELS = [
    {
        "id": 0, "slug": "doors-open", "title": "Doors open", "time": "3 min", "slide": "Slides 2, 10 & 12",
        "idea": "One request becomes one function execution. The first one on a new instance pays for INIT: the cold start.",
        "files": ["hello.py", "serverless.yml"],
        "brief": """
<p>Neon Meadow's ticketing runs on <b>Backstage</b>, a serverless platform running on your laptop. You never start a
server yourself. You write <b>functions</b>, and <code>serverless.yml</code> tells the platform <b>when</b> to run them.</p>
<p>Open <code>Workshop/functions/hello.py</code>. The code at the top of the file runs <b>once per instance</b>, during
the INIT phase. The <code>handler</code> runs on <b>every</b> request.</p>
<h4>Where you are on the ladder (slide 2)</h4>
<ul>
<li><b>Docker level:</b> you just did slides 5–6 yourself. <code>docker compose</code> built an image and started a
container, with ports 7070 and 7071 mapped to your laptop. You manage that container.</li>
<li><b>Serverless level:</b> your functions <i>inside</i> it have no Dockerfile, no port, no web server and no
<code>while True</code> loop. You only write a handler; the platform decides when an instance runs (slide 10).</li>
</ul>
""",
        "tasks": [
            "Call <code>GET /hello</code>: use the <b>Request</b> panel, or open <a href='http://localhost:7071/hello' target='_blank'>localhost:7071/hello</a>.",
            "Call it again a few times. In the timeline, the first bar has an amber <b>INIT</b> part. The others don't.",
            f"Leave <code>hello</code> alone for {int(IDLE_TTL)} seconds and watch its instance disappear (scale to zero). Then call it once more.",
            "Answer the questions below using what the timeline shows. Click a bar to see its details.",
        ],
        "questions": [
            {"key": "instance", "label": "Instance ID of a hello cold start (looks like i-3fa2c1)", "kind": "text"},
            {"key": "init_ms", "label": "How many ms did that cold start's INIT phase take?", "kind": "number"},
        ],
        "check_label": "Check my observations",
    },
    {
        "id": 1, "slug": "ticket-lookup", "title": "Ticket lookup", "time": "5 min", "slide": "Slides 11-12",
        "idea": "Functions are event-driven. Without a trigger in serverless.yml, nothing can ever run your code.",
        "files": ["lineup.py", "serverless.yml"],
        "brief": """
<p>Fans want to look up a show. The function <code>getEvent</code> already exists, but it has <b>no trigger</b>,
so nothing can reach it. On top of that, its code isn't written yet.</p>
<p>The lineup is in object storage: <code>storage.get_json("lineup.json")</code> (every laptop has its own random
lineup). Look at it under <b>Services → Storage</b>.</p>
<h4>Spec: <code>GET /events/{id}?currency=XXX</code></h4>
<ul>
<li><code>id</code> must look like <code>EV-</code> plus exactly 4 digits. Anything else → <b>400</b> with <code>{"error": "..."}</code></li>
<li>Valid format but not in the lineup → <b>404</b> with <code>{"error": "..."}</code></li>
<li><code>currency</code> is optional (default <code>EUR</code>), case-insensitive, and must be a key of
<code>currency_rates</code>. Otherwise → <b>400</b></li>
<li>Found → <b>200</b> with
<code>{"id", "artist", "stage", "starts_at", "price": {"amount": 64.5, "currency": "EUR"}}</code>.
<code>amount</code> = <code>price_eur_cents / 100 × rate</code>, rounded to 2 decimals.</li>
</ul>
""",
        "tasks": [
            "Add an <code>http</code> event for <code>GET /events/{id}</code> to <code>getEvent</code> in <code>serverless.yml</code>. Saving deploys automatically.",
            "Implement the spec in <code>lineup.py</code>. Path parameters are in <code>event[\"pathParameters\"]</code> and the query string is in <code>event[\"queryStringParameters\"]</code> (which can be <code>None</code>!).",
            "Run the check. It fires randomised requests built from <i>your</i> lineup.",
        ],
        "questions": [],
        "check_label": "Run check",
    },
    {
        "id": 2, "slug": "counter-lies", "title": "The counter lies", "time": "5 min", "slide": "Slides 11 & 15",
        "idea": "Instances come and go and never share memory. Anything that must be true for every user lives in a managed service.",
        "files": ["visits.py"],
        "brief": """
<p>Marketing wants a live visitor counter. <code>POST /visits</code> counts a visit and returns the number,
and <code>GET /visits</code> returns the total. It worked perfectly when the developer tested it alone.</p>
<p>The check sends a <b>burst</b> of concurrent visitors. The platform scales out to several instances, and each
instance has its own copy of the module's memory. The visitor numbers it hands out have to be unique, and the
total has to be exact.</p>
""",
        "tasks": [
            "First run the check against the current code and watch the timeline. Why do the numbers go wrong?",
            "Fix <code>visits.py</code> using the managed key-value store: <code>from backstage import kv</code>. See <b>SDK docs</b>.",
            "Pass the check, then answer the question about <i>your</i> passing run.",
        ],
        "questions": [
            {"key": "instances", "label": "In your passing run, how many different recordVisit instances served the burst?", "kind": "number"},
        ],
        "check_label": "Run burst",
    },
    {
        "id": 3, "slug": "cold-start-budget", "title": "Cold start budget", "time": "5 min", "slide": "Slide 14",
        "idea": "INIT runs once per instance; INVOKE runs every time. Expensive setup belongs in INIT, so warm requests are fast.",
        "files": ["seats.py"],
        "brief": f"""
<p>The seat-map page is slow. <code>GET /seats/{{section}}</code> downloads the whole seat map (a big object,
about 900&nbsp;ms) <b>on every request</b>.</p>
<p>Target: <b>warm</b> invocations at p95 &lt; {SEATS_P95_MS}&nbsp;ms. The response must stay correct: <code>200</code>
with <code>{{"section", "free", "rows"}}</code> for a known section (case-insensitive), and <code>404</code> for an unknown one.</p>
<p><b>Wait, didn't Level 2 say "don't keep things in memory"?</b> Think about the difference between the two
before you change anything.</p>
""",
        "tasks": [
            "Run the check once with the current code and look at the bar lengths in the timeline.",
            "Change <code>seats.py</code> so the seat map is not downloaded on every warm request.",
            "Pass the check. Then compare the INIT bar of a cold start before and after your change.",
        ],
        "questions": [],
        "check_label": "Run latency test",
    },
    {
        "id": 4, "slug": "too-slow-for-http", "title": "Too slow for HTTP", "time": "8 min", "slide": "Slides 13-14",
        "idea": "Functions have hard time limits. Slow work moves off the request path onto a queue and runs asynchronously.",
        "files": ["orders.py", "confirmations.py", "serverless.yml"],
        "brief": """
<p>Checkout is broken. <code>POST /orders</code> sends the confirmation mail <b>inside</b> the request. The mail
provider takes about 6 s, but <code>createOrder</code> has <code>timeout: 3</code>. The platform kills it and the
customer gets a 504.</p>
<p>Don't raise the timeout: customers won't wait 6 seconds. Answer quickly (<b>202 Accepted</b> with the
<code>order_id</code>) and let a <b>queue</b> trigger a second function that sends the mail.</p>
""",
        "tasks": [
            "In <code>orders.py</code>: instead of mailing, <code>queue.send(\"confirmations\", {...})</code> and return 202 with the <code>order_id</code>.",
            "In <code>serverless.yml</code>: add a function <code>sendConfirmation</code> with handler <code>confirmations.handler</code>, an <code>sqs: confirmations</code> event and a timeout long enough for the mail.",
            "Finish <code>confirmations.py</code>. The message body is a <b>string</b>: <code>json.loads(record[\"body\"])</code>.",
            "The check places orders and waits for exactly one mail per order.",
        ],
        "questions": [],
        "check_label": "Place test orders",
    },
    {
        "id": 5, "slug": "charged-twice", "title": "Charged twice", "time": "8 min", "slide": "Slide 13",
        "idea": "Queues deliver at least once, and failed messages are retried. Every side effect has to be idempotent.",
        "files": ["charge.py"],
        "brief": """
<p>The finance team is furious: some fans were charged <b>twice</b>. <code>chargeOrder</code> reads orders from
the <code>payments</code> queue. The code looks correct. So what went wrong?</p>
<p>The check sends a batch of orders and recreates real-world conditions:</p>
<ul>
<li>the queue sometimes delivers the <b>same message twice</b> (at-least-once delivery)</li>
<li>the payment provider sometimes <b>fails</b> (<code>PaymentError</code>: nothing charged)</li>
<li>the payment provider sometimes <b>charges and then times out</b> before answering (<code>PaymentTimeout</code>)</li>
</ul>
<p>Exceptions make the queue retry the message. Every order must end up charged <b>exactly once</b>, with nothing
left in the dead-letter queue (DLQ).</p>
""",
        "tasks": [
            "Run the check with the current code and look at the log lines and <b>Services → Payments</b>.",
            "Read the <code>payments</code> and <code>kv</code> sections of <b>SDK docs</b> carefully.",
            "Make <code>charge.py</code> safe to run any number of times for the same order.",
        ],
        "questions": [],
        "check_label": "Run payment batch",
    },
    {
        "id": 6, "slug": "the-drop", "title": "The drop", "time": "boss", "slide": "Slides 11, 14 & 15",
        "idea": "Scaling, concurrency limits, race conditions and pay-per-use cost, all at the same time.",
        "files": ["drop.py", "serverless.yml"],
        "brief": f"""
<p>Ticket sales for the headliner open. There are <b>{DROP_TICKETS} tickets</b> and about {DROP_FANS} fans, who all click
within ~2 seconds. Some of them double-click. The platform has a concurrency limit, so some requests get a
<b>429</b> and the fan's browser retries.</p>
<h4>Requirements for <code>POST /drop/buy</code> with body <code>{{"buyer": "b-123"}}</code></h4>
<ul>
<li>Exactly tickets <b>1…{DROP_TICKETS}</b> are sold, and each ticket number goes to <b>one</b> buyer.</li>
<li>No buyer ends up with two tickets, not even with a double-click.</li>
<li>After the sell-out → <b>409</b>. Never a 5xx.</li>
<li>A <code>200</code> body includes <code>"ticket"</code> (the number) and <code>"venue"</code> (from the seat map).</li>
<li>The total cost of <code>buyTicket</code> during the drop stays <b>≤ {DROP_BUDGET_GBS:g} GB-seconds</b>.</li>
<li>Store your data under KV keys that start with <code>drop:</code>. The check wipes those keys before every run.</li>
</ul>
""",
        "tasks": [
            "Run the drop against the current code. Count what goes wrong: overselling, duplicates, cost.",
            "Fix the race. <code>kv.get</code> followed by <code>kv.put</code> is not atomic.",
            "Fix the bill: GB-seconds = memorySize (GB) × billed time (s), INIT included.",
            "Answer the question about your passing drop.",
        ],
        "questions": [
            {"key": "throttled", "label": "In your passing drop, how many buyTicket requests were throttled (429)?", "kind": "number"},
        ],
        "check_label": "Start the drop",
    },
]


class CheckFailed(Exception):
    pass


class Levels:
    def __init__(self, rt, queues, kv, mail, payments, storage, state_dir: Path):
        self.rt, self.queues, self.kv, self.mail, self.payments, self.storage = rt, queues, kv, mail, payments, storage
        self.path = state_dir / "progress.json"
        self.progress: dict = json.loads(self.path.read_text()) if self.path.exists() else {}
        self.lock = asyncio.Lock()
        self.running: int | None = None

    # ---------- state ----------
    def _save(self):
        self.path.write_text(json.dumps(self.progress, indent=1))

    def state(self, lid: int) -> dict:
        return self.progress.setdefault(str(lid), {"checked": False, "answered": False, "passed": False, "data": {}})

    def public(self) -> list[dict]:
        out = []
        for lv in LEVELS:
            st = self.state(lv["id"])
            out.append({**{k: v for k, v in lv.items()}, "progress": {
                "checked": st["checked"], "answered": st["answered"], "passed": st["passed"],
                "has_solution": (SOLUTIONS / f"level{lv['id']}").exists()}})
        return out

    def _update_passed(self, lid: int):
        lv = LEVELS[lid]
        st = self.state(lid)
        st["passed"] = st["checked"] and (st["answered"] or not lv["questions"])
        self._save()

    def solution(self, lid: int) -> list[dict]:
        if not self.state(lid)["passed"]:
            return []
        folder = SOLUTIONS / f"level{lid}"
        files = []
        for f in sorted(folder.iterdir()) if folder.exists() else []:
            files.append({"name": f.name, "content": f.read_text(encoding="utf-8")})
        return files

    def reset(self, lid: int):
        self.progress.pop(str(lid), None)
        self._save()

    # ---------- answers ----------
    def answer(self, lid: int, answers: dict) -> dict:
        lv = LEVELS[lid]
        st = self.state(lid)
        if lid == 0:
            ok, feedback = self._answer0(answers)
        else:
            if not st["checked"]:
                return {"ok": False, "feedback": {"_": "Pass the check first: the questions are about your passing run."}}
            ok, feedback = True, {}
            for q in lv["questions"]:
                expected = st["data"].get(q["key"])
                try:
                    given = int(str(answers.get(q["key"], "")).strip())
                except ValueError:
                    given = None
                if given != expected:
                    ok = False
                    feedback[q["key"]] = "Not what the platform recorded for your passing run. Look again."
                else:
                    feedback[q["key"]] = "Correct."
        st["answered"] = ok
        self._update_passed(lid)
        return {"ok": ok, "feedback": feedback, "passed": st["passed"]}

    def _answer0(self, answers: dict):
        colds = [r for r in self.rt.records if r["fn"] == "hello" and r["cold"] and r["status"] == "ok"]
        inst = str(answers.get("instance", "")).strip().lower()
        match = next((r for r in colds if r["instance"] == inst), None)
        fb = {}
        ok = True
        if not match:
            ok = False
            fb["instance"] = ("No successful hello cold start ran on that instance. Click an invocation bar with an "
                              "amber INIT section and copy its instance ID.")
        else:
            fb["instance"] = "Correct."
        try:
            ms = float(str(answers.get("init_ms", "")).replace(",", ".").strip())
        except ValueError:
            ms = None
        if match and ms is not None:
            real = match["init_ms"]
            if abs(ms - real) <= max(40, real * 0.2):
                fb["init_ms"] = f"Correct: the platform recorded {real:.0f} ms."
            else:
                ok = False
                fb["init_ms"] = "That's not the INIT time of that cold start. Look at the details of that bar."
        elif ms is None:
            ok = False
            fb["init_ms"] = "Enter a number."
        return ok, fb

    # ---------- checks ----------
    async def run_check(self, lid: int):
        if self.lock.locked():
            return {"started": False, "reason": f"Level {self.running} check is still running"}
        asyncio.create_task(self._run(lid))
        return {"started": True}

    def _say(self, lid, line, kind="info"):
        bus.publish({"type": "check", "level": lid, "line": line, "kind": kind, "ts": now_ms()})

    async def _run(self, lid: int):
        async with self.lock:
            self.running = lid
            bus.publish({"type": "check_start", "level": lid, "ts": now_ms()})
            st = self.state(lid)
            passed, summary = False, ""
            try:
                fn = getattr(self, f"_check{lid}")
                data = await fn(lid) or {}
                st["data"] = data
                st["checked"] = True
                if LEVELS[lid]["questions"] and lid != 0:
                    st["answered"] = False
                passed = True
                summary = "All checks passed." + (" Now answer the questions." if LEVELS[lid]["questions"] else "")
                self._say(lid, summary, "ok")
            except CheckFailed as e:
                st["checked"] = False
                summary = str(e)
                self._say(lid, summary, "fail")
            except Exception as e:  # noqa: BLE001
                st["checked"] = False
                summary = f"The check itself crashed: {type(e).__name__}: {e}"
                self._say(lid, summary, "fail")
            finally:
                self.queues.duplicate_hook = None
                self.payments.plan.clear()
                self.running = None
            self._update_passed(lid)
            bus.publish({"type": "check_done", "level": lid, "checked": passed, "passed": st["passed"],
                         "summary": summary, "ts": now_ms()})

    def _need_function(self, name: str):
        if not self.rt.config or name not in self.rt.config.functions:
            raise CheckFailed(f"Function '{name}' is not deployed. Check serverless.yml.")
        return self.rt.config.functions[name]

    @staticmethod
    async def _load(jobs: list[dict]) -> list[dict]:
        """Fire test traffic from a separate process (keeps the platform's event loop free)."""
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "stagehand.loadgen", cwd=str(Path(__file__).resolve().parent.parent),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        out, err = await proc.communicate(json.dumps({"base": GATEWAY, "jobs": jobs}).encode())
        if proc.returncode != 0:
            raise RuntimeError(f"load generator failed: {err.decode()[-300:]}")
        return json.loads(out)

    @staticmethod
    def _json(resp: httpx.Response):
        try:
            return resp.json()
        except ValueError:
            return None

    # Level 0 -----------------------------------------------------------
    async def _check0(self, lid):
        recs = [r for r in self.rt.records if r["fn"] == "hello" and r["status"] == "ok"]
        cold = [r for r in recs if r["cold"]]
        warm = [r for r in recs if not r["cold"]]
        self._say(lid, f"hello: {len(cold)} cold start(s), {len(warm)} warm invocation(s) recorded.")
        if not cold or not warm:
            raise CheckFailed("Call GET /hello a few times: you need at least one cold AND one warm invocation.")
        self._say(lid, "Cold and warm invocations seen.", "ok")
        # scale to zero: a cold start that happened at least IDLE_TTL after the previous hello invocation
        recs_sorted = sorted(recs, key=lambda r: r["start"])
        seen_scale = any(b["cold"] and b["start"] - a.get("end", a["start"]) >= IDLE_TTL * 1000 - 1500
                         for a, b in zip(recs_sorted, recs_sorted[1:]))
        if not seen_scale:
            raise CheckFailed(f"Not yet: wait at least {int(IDLE_TTL)} s without calling hello, so its instance is "
                              "shut down, then call it again.")
        self._say(lid, "Scale to zero observed: the instance was shut down and a new one booted.", "ok")
        return {}

    # Level 1 -----------------------------------------------------------
    async def _check1(self, lid):
        fn = self._need_function("getEvent")
        if not any(r.method in ("GET", "ANY") and r.regex.fullmatch("/events/EV-1234") for r in fn.routes):
            raise CheckFailed("getEvent has no http trigger that matches GET /events/{id} yet.")
        self._say(lid, "Trigger found: GET /events/{id} → getEvent.", "ok")
        lineup = self.storage.objects["lineup.json"]
        events = lineup["events"]
        rates = lineup["currency_rates"]
        known = {e["id"] for e in events}
        rnd = random.Random()
        cases = []
        for e in rnd.sample(events, 6):
            cur = rnd.choice([None, "EUR", "usd", "GBP", "Usd", "gbp"])
            cases.append(("ok", e, cur))
        for bad in ["ev-" + str(rnd.randint(1000, 9999)), "EV-" + str(rnd.randint(10, 999)), "EV-12a4",
                    str(rnd.randint(1000, 9999)), "EV-" + str(rnd.randint(10000, 99999))]:
            cases.append(("400", bad, None))
        while len([c for c in cases if c[0] == "404"]) < 3:
            cand = f"EV-{rnd.randint(1000, 9999)}"
            if cand not in known:
                cases.append(("404", cand, None))
        for cur in ["JPY", "BTC"]:
            cases.append(("400cur", rnd.choice(events), cur))
        rnd.shuffle(cases)
        async with httpx.AsyncClient(base_url=GATEWAY, timeout=15) as client:
            for kind, item, cur in cases:
                eid = item["id"] if isinstance(item, dict) else item
                params = {"currency": cur} if cur else None
                url = f"/events/{eid}" + (f"?currency={cur}" if cur else "")
                r = await client.get(f"/events/{eid}", params=params)
                body = self._json(r)
                if kind in ("400", "400cur", "404"):
                    want = 404 if kind == "404" else 400
                    if r.status_code != want:
                        raise CheckFailed(f"GET {url} → expected {want}, got {r.status_code}: {r.text[:160]}")
                    if not isinstance(body, dict) or not body.get("error"):
                        raise CheckFailed(f"GET {url} → {want} is right, but the body needs an \"error\" message.")
                    self._say(lid, f"GET {url} → {want} ✓")
                    continue
                if r.status_code != 200:
                    raise CheckFailed(f"GET {url} → expected 200, got {r.status_code}: {r.text[:160]}")
                if not isinstance(body, dict):
                    raise CheckFailed(f"GET {url} → body is not a JSON object.")
                for k in ("id", "artist", "stage", "starts_at"):
                    if body.get(k) != item[k]:
                        raise CheckFailed(f"GET {url} → \"{k}\" should be {item[k]!r}, got {body.get(k)!r}")
                code = (cur or "EUR").upper()
                want_amount = round(item["price_eur_cents"] / 100 * rates[code], 2)
                price = body.get("price") or {}
                if not isinstance(price, dict) or price.get("currency") != code:
                    raise CheckFailed(f"GET {url} → price.currency should be \"{code}\", got {price!r}")
                try:
                    amount = float(price.get("amount"))
                except (TypeError, ValueError):
                    raise CheckFailed(f"GET {url} → price.amount should be a number, got {price.get('amount')!r}")
                if abs(amount - want_amount) > 0.011:
                    raise CheckFailed(f"GET {url} → price.amount should be {want_amount}, got {amount}")
                self._say(lid, f"GET {url} → 200, {item['artist']}, {amount} {code} ✓")
        return {}

    # Level 2 -----------------------------------------------------------
    async def _check2(self, lid):
        self._need_function("recordVisit")
        self._need_function("getVisits")
        burst = 150
        async with httpx.AsyncClient(base_url=GATEWAY, timeout=20,
                                     limits=httpx.Limits(max_connections=200)) as client:
            r0 = await client.get("/visits")
            if r0.status_code != 200:
                raise CheckFailed(f"GET /visits → {r0.status_code}: {r0.text[:160]}")
            before = (self._json(r0) or {}).get("visits")
            if not isinstance(before, int):
                raise CheckFailed("GET /visits should return {\"visits\": <number>}")
            self._say(lid, f"Total before the burst: {before}. Sending {burst} concurrent visitors…")
            t_start = now_ms()
            results = await self._load([{"key": i, "method": "POST", "path": "/visits", "json": {},
                                         "delay": random.uniform(0, 0.3), "retries": 15} for i in range(burst)])
            t_end = now_ms()
            numbers = [(r["body"] or {}).get("visits") if isinstance(r["body"], dict) else None
                       for r in results if r["status"] == 200]
            errors = [f"{r['status']} {str(r['body'])[:120]}" for r in results if r["status"] != 200]
            if errors:
                raise CheckFailed(f"{len(errors)} visit(s) failed, e.g. {errors[0]}")
            r1 = await client.get("/visits")
            after = (self._json(r1) or {}).get("visits")
        insts = {r["instance"] for r in self.rt.records
                 if r["fn"] == "recordVisit" and t_start <= r["start"] <= t_end and r["status"] == "ok"}
        self._say(lid, f"Burst done: {len(numbers)} visits recorded by the platform.")
        self._say(lid, f"Total after the burst: {after} (expected {before + burst if isinstance(before, int) else '?'}).")
        dupes = len(numbers) - len(set(numbers))
        if dupes:
            raise CheckFailed(f"{dupes} visitors were given a visitor number someone else also got. "
                              "Several instances each count on their own.")
        if after != before + burst:
            raise CheckFailed(f"GET /visits says {after}, but {burst} visits were added to {before}. "
                              "getVisits can't see what recordVisit's instances counted.")
        if len(insts) < 2:
            raise CheckFailed("The burst only used one instance, which doesn't prove anything. Run it again.")
        self._say(lid, "Every visitor number was unique and the total is exact.", "ok")
        return {"instances": len(insts)}

    # Level 3 -----------------------------------------------------------
    async def _check3(self, lid):
        self._need_function("getSeats")
        seatmap = self.storage.objects["seatmap.json"]
        sections = {s["section"]: s for s in seatmap["sections"]}
        rnd = random.Random()
        t_start = now_ms()
        async with httpx.AsyncClient(base_url=GATEWAY, timeout=20) as client:
            self._say(lid, "Warming up…")
            await client.get("/seats/A")
            self._say(lid, "Sending 30 requests one after another…")
            for i in range(30):
                if i % 10 == 9:
                    sec = rnd.choice(["Z", "Q", "AA"])
                else:
                    sec = rnd.choice(list(sections))
                    sec = sec.lower() if rnd.random() < 0.3 else sec
                r = await client.get(f"/seats/{sec}")
                body = self._json(r) or {}
                if sec.upper() not in sections:
                    if r.status_code != 404:
                        raise CheckFailed(f"GET /seats/{sec} → expected 404, got {r.status_code}")
                    continue
                s = sections[sec.upper()]
                if r.status_code != 200 or body.get("free") != s["free"] or body.get("rows") != s["rows"] \
                        or body.get("section") != s["section"]:
                    raise CheckFailed(f"GET /seats/{sec} → wrong answer ({r.status_code} {r.text[:140]}). "
                                      f"Expected section {s['section']} with {s['free']} free and {s['rows']} rows.")
        warm = [r["duration_ms"] for r in self.rt.records
                if r["fn"] == "getSeats" and r["start"] >= t_start and not r["cold"] and r["status"] == "ok"]
        if len(warm) < 10:
            raise CheckFailed("Too few warm invocations were measured. Is getSeats crashing or timing out?")
        p95 = statistics.quantiles(warm, n=20)[18]
        self._say(lid, f"Warm invocations: {len(warm)}, p95 = {p95:.0f} ms (target < {SEATS_P95_MS} ms)")
        if p95 >= SEATS_P95_MS:
            raise CheckFailed(f"Warm p95 is {p95:.0f} ms. Every warm request is still doing the slow work.")
        self._say(lid, "Answers correct and warm requests are fast.", "ok")
        return {"p95": round(p95)}

    # Level 4 -----------------------------------------------------------
    async def _check4(self, lid):
        self._need_function("createOrder")
        self.queues.purge("confirmations")
        rnd = random.Random()
        orders = [{"buyer": f"b-{rnd.randint(1000, 9999)}", "event_id": "EV-0000",
                   "email": f"fan{rnd.randint(100, 999)}@{rnd.choice(['example.com', 'example.org', 'mail.test'])}"}
                  for _ in range(4)]
        self._say(lid, f"Placing {len(orders)} orders at the same time…")
        mail_before = len(self.mail.sent)
        async with httpx.AsyncClient(base_url=GATEWAY, timeout=20) as client:
            async def place(o):
                t = time.perf_counter()
                r = await client.post("/orders", json=o)
                return o, r, (time.perf_counter() - t) * 1000

            results = await asyncio.gather(*[place(o) for o in orders])
        expected = {}
        for o, r, ms in results:
            body = self._json(r) or {}
            if r.status_code >= 300:
                raise CheckFailed(f"POST /orders → {r.status_code} after {ms:.0f} ms: {r.text[:160]}")
            if not body.get("order_id"):
                raise CheckFailed("POST /orders must return the \"order_id\".")
            if ms > 2500:
                raise CheckFailed(f"POST /orders took {ms:.0f} ms. The customer is still waiting for the mail.")
            if r.status_code != 202:
                self._say(lid, f"Tip: 202 Accepted describes this better than {r.status_code}.")
            expected[body["order_id"]] = o["email"]
            self._say(lid, f"Order {body['order_id']} answered in {ms:.0f} ms ✓")
        consumers = self.rt.config.consumers("confirmations") if self.rt.config else []
        if not consumers:
            raise CheckFailed("Orders are fast now, but no function is triggered by the \"confirmations\" queue yet "
                              "(an sqs event in serverless.yml). The mails pile up in the queue.")
        self._say(lid, f"Queue consumer found: {consumers[0].name}.", "ok")
        self._say(lid, "Waiting for the confirmation mails (the provider takes ~6 s)…")
        deadline = time.time() + 30
        while time.time() < deadline:
            mails = self.mail.sent[mail_before:]
            got = {m["order_id"] for m in mails}
            if set(expected) <= got:
                break
            await asyncio.sleep(0.5)
        await asyncio.sleep(1.0)
        mails = self.mail.sent[mail_before:]
        for oid, email in expected.items():
            mine = [m for m in mails if m["order_id"] == oid]
            if not mine:
                raise CheckFailed(f"No mail arrived for order {oid} within 30 s. Check the timeline and logs of the consumer.")
            if len(mine) > 1:
                raise CheckFailed(f"Order {oid} got {len(mine)} mails.")
            if mine[0]["email"] != email:
                raise CheckFailed(f"Order {oid}: the mail went to {mine[0]['email']} instead of {email}.")
            self._say(lid, f"Mail for {oid} delivered to {email} ✓")
        return {}

    # Level 5 -----------------------------------------------------------
    async def _check5(self, lid):
        fn = self._need_function("chargeOrder")
        if "payments" not in fn.queues:
            raise CheckFailed("chargeOrder must keep its sqs: payments trigger.")
        self.payments.reset()
        self.queues.purge("payments")
        rnd = random.Random()
        orders = [{"order_id": f"ord_{rnd.randrange(16**6):06x}", "amount_cents": rnd.randrange(2950, 12950, 50)}
                  for _ in range(12)]
        ids = [o["order_id"] for o in orders]
        rnd.shuffle(ids)
        for oid in ids[:3]:
            self.payments.plan[oid] = "fail_first"
        for oid in ids[3:6]:
            self.payments.plan[oid] = "lost_first"
        dup_ids = set(rnd.sample([o["order_id"] for o in orders], 4))
        self.queues.duplicate_hook = lambda m: json.loads(m.body).get("order_id") in dup_ids
        self._say(lid, f"Sending {len(orders)} orders to the payments queue (with duplicates and provider failures)…")
        for o in orders:
            self.queues.send("payments", json.dumps(o))
        deadline = time.time() + 45
        await asyncio.sleep(1.0)
        while time.time() < deadline and self.queues.depth("payments") > 0:
            await asyncio.sleep(0.5)
        if self.queues.depth("payments") > 0:
            raise CheckFailed("The payments queue did not drain within 45 s.")
        await asyncio.sleep(0.5)
        dlq = [json.loads(m.body)["order_id"] for m in self.queues.dlq.get("payments", [])]
        problems = []
        for o in orders:
            charges = [c for c in self.payments.charges if c["order_id"] == o["order_id"]]
            if len(charges) != 1:
                problems.append(f"{o['order_id']} charged {len(charges)}×")
            elif charges[0]["amount_cents"] != o["amount_cents"]:
                problems.append(f"{o['order_id']} charged the wrong amount")
        for p in problems:
            self._say(lid, p, "fail")
        if dlq:
            self._say(lid, f"{len(dlq)} message(s) ended up in the dead-letter queue.", "fail")
        if problems or dlq:
            raise CheckFailed(f"{len(problems)} of {len(orders)} orders were not charged exactly once"
                              + (f", and {len(dlq)} message(s) went to the DLQ" if dlq else "") + ".")
        self._say(lid, f"All {len(orders)} orders charged exactly once, despite duplicates and failures.", "ok")
        return {}

    # Level 6 -----------------------------------------------------------
    async def _check6(self, lid):
        self._need_function("buyTicket")
        self.kv.clear_prefix("drop:")
        rnd = random.Random()
        buyers = [f"b-{i:04d}-{rnd.randrange(16**3):03x}" for i in range(DROP_FANS)]
        self._say(lid, f"Tickets: {DROP_TICKETS}. Fans: {len(buyers)}. Opening the sale…")
        jobs = []
        for b in buyers:
            delay = rnd.uniform(0, 2.0)
            jobs.append({"key": b, "method": "POST", "path": "/drop/buy", "json": {"buyer": b}, "delay": delay,
                         "retries": 15})
            if rnd.random() < 0.25:  # double-click
                jobs.append({"key": b, "method": "POST", "path": "/drop/buy", "json": {"buyer": b},
                             "delay": delay + rnd.uniform(0, 0.08), "retries": 15})
        t_start = now_ms()
        results = await self._load(jobs)
        t_end = now_ms()
        responses = [(r["key"], r["status"], r["body"] if isinstance(r["body"], dict) else None) for r in results]
        await asyncio.sleep(0.3)
        recs = [r for r in self.rt.records if r["fn"] == "buyTicket" and t_start <= r["start"] <= t_end]
        gbs = sum(r.get("gbs", 0) for r in recs)
        throttled = sum(1 for r in recs if r["status"] == "throttled")
        cold = sum(1 for r in recs if r["cold"])
        codes: dict[int, int] = {}
        for _, c, _ in responses:
            codes[c] = codes.get(c, 0) + 1
        self._say(lid, "Responses: " + ", ".join(f"{k}×{v}" for k, v in sorted(codes.items())))
        self._say(lid, f"Invocations: {len([r for r in recs if r['status'] != 'throttled'])}, cold starts: {cold}, "
                       f"cost: {gbs:.1f} GB-s (budget {DROP_BUDGET_GBS:g})")
        problems = []
        five = sum(v for k, v in codes.items() if k >= 500)
        if five:
            problems.append(f"{five} request(s) got a 5xx error")
        ticket_owner: dict = {}
        buyer_tickets: dict[str, set] = {}
        bad_body = 0
        for buyer, code, body in responses:
            if code != 200:
                continue
            if not isinstance(body, dict) or "ticket" not in body or not body.get("venue"):
                bad_body += 1
                continue
            t = body["ticket"]
            ticket_owner.setdefault(t, set()).add(buyer)
            buyer_tickets.setdefault(buyer, set()).add(t)
        if bad_body:
            problems.append(f"{bad_body} successful response(s) are missing \"ticket\" or \"venue\"")
        shared = [t for t, owners in ticket_owner.items() if len(owners) > 1]
        if shared:
            problems.append(f"{len(shared)} ticket number(s) were sold to more than one fan (e.g. #{shared[0]})")
        outside = [t for t in ticket_owner if not isinstance(t, int) or not 1 <= t <= DROP_TICKETS]
        if outside:
            problems.append(f"{len(outside)} ticket number(s) outside 1…{DROP_TICKETS} (oversold!)")
        greedy = [b for b, ts in buyer_tickets.items() if len(ts) > 1]
        if greedy:
            problems.append(f"{len(greedy)} fan(s) got more than one ticket")
        valid = {t for t in ticket_owner if isinstance(t, int) and 1 <= t <= DROP_TICKETS}
        if len(valid) != DROP_TICKETS:
            problems.append(f"only {len(valid)} of {DROP_TICKETS} tickets were sold")
        if not any(c == 409 for _, c, _ in responses):
            problems.append("nobody got a 409 after the sell-out")
        if gbs > DROP_BUDGET_GBS:
            problems.append(f"the drop cost {gbs:.1f} GB-s, over the {DROP_BUDGET_GBS:g} GB-s budget")
        for p in problems:
            self._say(lid, p, "fail")
        if problems:
            raise CheckFailed(f"The drop failed on {len(problems)} requirement(s).")
        self._say(lid, f"Sold out cleanly: {DROP_TICKETS} tickets, {DROP_TICKETS} different fans, "
                       f"{gbs:.1f} GB-s.", "ok")
        return {"throttled": throttled}


def snake(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", s.lower())
