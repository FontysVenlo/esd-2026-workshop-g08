import json

from backstage import storage

# Runs once per instance (INIT). Every warm invocation reuses it.
SEATMAP = storage.get_json("seatmap.json")
SECTIONS = {s["section"]: s for s in SEATMAP["sections"]}


def get_seats(event, context):
    wanted = event["pathParameters"]["section"].upper()
    section = SECTIONS.get(wanted)
    if section is None:
        return {"statusCode": 404, "body": json.dumps({"error": f"unknown section {wanted}"})}
    return {
        "statusCode": 200,
        "body": json.dumps({"section": wanted, "free": section["free"], "rows": section["rows"]}),
    }
