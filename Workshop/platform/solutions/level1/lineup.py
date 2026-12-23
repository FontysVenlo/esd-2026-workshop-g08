import json
import re

from backstage import storage

ID_PATTERN = re.compile(r"EV-\d{4}")


def respond(status, payload):
    return {"statusCode": status, "headers": {"Content-Type": "application/json"}, "body": json.dumps(payload)}


def get_event(event, context):
    event_id = (event.get("pathParameters") or {}).get("id", "")
    if not ID_PATTERN.fullmatch(event_id):
        return respond(400, {"error": "id must look like EV-1234"})

    lineup = storage.get_json("lineup.json")
    query = event.get("queryStringParameters") or {}
    currency = (query.get("currency") or "EUR").upper()
    rate = lineup["currency_rates"].get(currency)
    if rate is None:
        return respond(400, {"error": f"unsupported currency {currency}"})

    show = next((e for e in lineup["events"] if e["id"] == event_id), None)
    if show is None:
        return respond(404, {"error": f"no event {event_id}"})

    return respond(200, {
        "id": show["id"],
        "artist": show["artist"],
        "stage": show["stage"],
        "starts_at": show["starts_at"],
        "price": {"amount": round(show["price_eur_cents"] / 100 * rate, 2), "currency": currency},
    })
