Queues guarantee **at-least-once** delivery: a message can arrive twice, and any exception makes it come back.
So "charge, then crash before acknowledging" means the order is charged again on the retry.

Tracking "already charged" yourself doesn't fully work: if you mark the order *after* charging, a timeout after a
successful charge leads to a second charge. If you mark it *before*, a failed charge never gets retried.

The robust fix is to make the side effect itself idempotent: give the provider an **idempotency key** that is
the same on every retry (the order ID). Stripe, Adyen and most payment APIs support exactly this. The
alternative that also passes: `kv.put_if_absent` as a lock, removed again only on a definite `PaymentError`.

On AWS: SQS standard queues are at-least-once, and Lambda Powertools has an `@idempotent` decorator for this.

Back to the talk
- Slide 13 said a distributed design has to decide "how failures are retried". Retries are only safe when the
  work is idempotent.
- Slide 14, harder debugging: one order crossed a queue, a function and a payment provider. The request ID on every
  invocation (click a bar → Inspect) is the correlation ID that lets you follow it.
