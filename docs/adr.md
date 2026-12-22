# ADR

## Data Platform

Kafka, Postgres and a Redis-compatible store are needed, at low cost since this is not a long live project and is for mostly experimentation. The options are either managed (i.e. Aiven) or self hosted next to the services on the cloud provider. Running it on personal cluster is a possibility however for current replay experimentation try to consolidate everything on a provider might remove some external factors.

Decision: self host Redpanda, Postgres and Valkey next to the services.

## Services platform

There are gonna be 5 services and they need to run somewhere that is not on the same machine (else it is kinda defeat the whole purpose). My cluster is not big enough to provide that. Running it on cloud provider is a better option however the cost would be a major issue. The direction maybe better for the repo to also handle infrastructure and setup Terraform to spawn and despawn instances in short interval during testing/running. Running result then can be stored on my own cluster.

## Saga

The orders service orchestrates it. It becomes the central service but the whole flow is in one place so it is easier to test and follow.

## Outbox

Debezium relays the outbox table to Kafka. It needs Kafka Connect, which is one more thing to run, but I need it for CDC later anyway. Messages can be sent twice so consumers need to skip the ones they already handled.
