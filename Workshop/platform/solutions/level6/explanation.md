Three problems at once:

1. **Race condition**: `kv.get` and then `kv.put` lets 20 instances all read "sold = 41" and all sell ticket 42.
   `kv.incr` hands out each number exactly once. Numbers above the capacity mean "sold out".
2. **Double clicks**: two requests from the same fan run in parallel on different instances. `kv.put_if_absent`
   on a per-buyer key makes sure only one of them buys. The other one returns the same ticket (or an error).
3. **Cost**: you pay memorySize × duration, INIT included. Downloading the seat map on every request at 2048 MB is
   expensive. Load it once at INIT (Level 3) and pick a memory size that fits (it needs ~400 MB): 512 MB.

Throttling (429) is the platform protecting itself and downstream services. Clients retry with backoff.

Back to the talk
- Slide 11 said scaling is automatic, but capacity is not infinite: the 429s were the concurrency limit.
- Slide 14, "costs can become harder to predict": the starter sold the same 100 tickets for roughly 20× the
  GB-seconds of the fixed version, only because of memory size and setup work in the handler.
- Slides 15–16: a ticket drop is the textbook good fit: bursty, event-driven, and idle the rest of the day. A server
  sized for this peak would sit almost empty all year. A steady, always-busy workload is the opposite case
  (slide 15 calls that a "less natural fit").
