"""Level 3 · Cold start budget: GET /seats/{section}"""
import json

from backstage import storage


def get_seats(event, context):
    seatmap = storage.get_json("seatmap.json")  # big object, ~900 ms to download

    wanted = event["pathParameters"]["section"].upper()
    for section in seatmap["sections"]:
        if section["section"] == wanted:
            return {
                "statusCode": 200,
                "body": json.dumps({"section": wanted, "free": section["free"], "rows": section["rows"]}),
            }
    return {"statusCode": 404, "body": json.dumps({"error": f"unknown section {wanted}"})}
