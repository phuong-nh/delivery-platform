# Run from the repo root in every terminal: source deploy/aiven/env.sh
set -a
source .env.aiven
set +a
[ -f "$KAFKA_CA_FILE" ] || echo "Missing $KAFKA_CA_FILE, download it from the Kafka service in Aiven"

# There is no psql or rpk on this machine, so use the ones in the images
aiven_psql() { # aiven_psql <database> [psql options]
    local db=$1
    shift
    podman run --rm -i --network host docker.io/library/postgres:18.7-alpine3.25 \
        psql "postgresql://$PG_USER:$PG_PASSWORD@$PG_HOST:$PG_PORT/$db?sslmode=require" "$@"
}

aiven_rpk() {
    podman run --rm -i --network host -v "$PWD/$KAFKA_CA_FILE:/ca.pem:ro,z" \
        --entrypoint rpk docker.io/redpandadata/redpanda:v26.1.22 "$@" \
        -X brokers="$KAFKA_BOOTSTRAP_SERVERS" -X tls.ca=/ca.pem \
        -X user="$KAFKA_SASL_USERNAME" -X pass="$KAFKA_SASL_PASSWORD" \
        -X sasl.mechanism=SCRAM-SHA-256
}
