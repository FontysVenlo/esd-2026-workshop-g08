Level 2 said "don't keep state in memory", and now we keep the seat map in memory. The difference:

- **State** (the visitor count) is the truth. If an instance loses it, or two instances disagree, the answer is wrong.
- A **cache** (the seat map) is a copy of something that lives in storage. If an instance loses it, it just downloads
  it again. Every instance has its own copy, and that's fine.

Code at module level runs once in INIT, so the cold start gets a bit slower and every warm request gets fast.
This is the standard Lambda advice: create SDK clients, DB connections and load config/models outside the handler.

In a real system the seat map changes as tickets sell, so you'd add a TTL (re-download after N seconds).

Back to the talk
- Slide 14 named cold starts as a trade-off that "can matter on some platforms". You measured it, and moved the
  cost to where it hurts least: once per instance instead of on every request.
