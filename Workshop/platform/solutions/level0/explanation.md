What you saw
- The first request to `hello` had to wait for a new instance: the platform found room, started a Python process and
  imported hello.py (INIT). That is the **cold start**.
- The following requests reused that warm instance: same instance ID, no INIT, much faster.
- After a period of no traffic, the platform shut the instance down: **scale to zero**. You stop paying, but the next
  request is cold again.

On AWS Lambda this is exactly the same: INIT duration is shown as "Init Duration" in the REPORT log line of a
cold start, and idle execution environments are recycled after a few minutes.

Back to the talk
- Slide 12 said "one request becomes one function execution", with the caveat that platforms reuse warm
  environments. That is what you saw: one *execution* per request, but not one new *instance* per request.
- Slide 11, usage-based cost: an instance that scaled to zero costs nothing. The price is the next cold start.
