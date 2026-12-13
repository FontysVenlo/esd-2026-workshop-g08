"""Level 2 · The counter lies: POST /visits and GET /visits"""
import json

visits = 0  # lives in the memory of THIS instance


def record_visit(event, context):
    global visits
    visits += 1
    return {"statusCode": 200, "body": json.dumps({"visits": visits})}


def get_visits(event, context):
    return {"statusCode": 200, "body": json.dumps({"visits": visits})}
