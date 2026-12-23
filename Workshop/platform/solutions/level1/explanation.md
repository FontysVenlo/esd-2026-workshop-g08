Key point: a function on its own does nothing. The **event** in serverless.yml connects a trigger
(here: an HTTP route on the API gateway) to the code. On AWS this is the `events: - http:` section,
which creates an API Gateway route that invokes the Lambda.

The platform hands you everything as one `event` dict: path parameters, query string (can be None!),
headers and body. You answer with {statusCode, headers, body}, and body must be a string.

Back to the talk
- Slide 11, event-driven: code runs *because something happened*. No event, no execution.
- Slide 12 walked through exactly this: request → trigger matches → function validates input → 200 + JSON, and an
  error response when the input is wrong.
