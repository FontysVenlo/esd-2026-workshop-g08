Functions have hard limits (on Lambda: up to 15 minutes, but behind API Gateway an HTTP request gives up after
~30 s, and users give up much sooner). The fix is to take slow work **off the request path**:

1. The HTTP function does the minimum, puts a message on a queue and answers **202 Accepted** straight away.
2. The queue triggers a second function that does the slow work, with its own, longer timeout.

On AWS: SQS + a Lambda with an `sqs` event. If the mail provider is down, the message is simply retried,
and the customer never noticed.

Back to the talk
- Slide 14, execution limits: the 3 s timeout shaped the design, exactly as the talk said limits would.
- Slide 13, async work: the queue is the "async work" building block, and it buffers work so the HTTP function
  doesn't have to do everything immediately.
