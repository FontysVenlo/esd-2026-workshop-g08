"""Level 0 · Doors open. You don't need to change anything here: just watch what happens."""
import json
import time

# Everything at the top of the file runs ONCE per instance, while it boots (the INIT phase).
BOOTED_AT = time.time()
print("INIT: a fresh instance is booting")


def handler(event, context):
    # The handler runs on EVERY invocation.
    print(f"INVOKE: {event['httpMethod']} {event['path']} on instance {context.instance_id}")
    return {
        "statusCode": 200,
        "body": json.dumps({
            "message": "Welcome to Neon Meadow 2027!",
            "instance": context.instance_id,
            "instance_age_seconds": round(time.time() - BOOTED_AT, 1),
        }),
    }
