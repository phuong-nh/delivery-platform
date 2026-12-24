#!/usr/bin/env bash
# Creates the databases, tables, couriers and topics on Aiven. Safe to run again.
set -euo pipefail
source deploy/aiven/env.sh

for service in orders payments dispatch; do
    aiven_psql defaultdb -c "CREATE DATABASE $service" || true # already exists
    aiven_psql "$service" -q -v ON_ERROR_STOP=1 <"services/$service/schema.sql"
done
aiven_psql dispatch <services/dispatch/seed.sql

aiven_rpk topic create --if-not-exists -p 3 $(cat deploy/topics.txt)
