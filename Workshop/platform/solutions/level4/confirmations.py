import json

from backstage import mail


def handler(event, context):
    for record in event["Records"]:
        message = json.loads(record["body"])
        mail.send_confirmation(message["email"], message["order_id"])
