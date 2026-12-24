#!/usr/bin/env bash
# Registers the outbox connectors, or updates them. Works for local and Aiven.
for service in orders payments dispatch; do
    curl -s -o /dev/null -w "$service %{http_code}\n" -X PUT \
        "localhost:8083/connectors/$service-outbox/config" \
        -H 'Content-Type: application/json' -d "@deploy/debezium/$service-outbox.json"
done
sleep 5
curl -s 'localhost:8083/connectors?expand=status' | python3 -c "
import json, sys
for name, info in json.load(sys.stdin).items():
    print(name, [task['state'] for task in info['status']['tasks']])"
