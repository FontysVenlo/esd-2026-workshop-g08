"""Level 4 · Sends confirmation mails. Should be triggered by the "confirmations" queue."""
import json

from backstage import mail


def handler(event, context):
    for record in event["Records"]:
        # TODO: read the message (record["body"] is a string) and send the confirmation mail
        pass
