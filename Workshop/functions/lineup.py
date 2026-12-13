"""Level 1 · Ticket lookup: GET /events/{id}?currency=XXX

The full spec is in the control room (Level 1).
"""
import json

from backstage import storage


def get_event(event, context):
    # Tip: print(event) shows you exactly what the platform hands you.
    lineup = storage.get_json("lineup.json")

    # TODO: implement the spec
    return {"statusCode": 501, "body": json.dumps({"error": "not implemented yet"})}
