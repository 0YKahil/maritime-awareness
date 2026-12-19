#!/bin/bash
# Creates the Kafka topics from inside Docker, with the same settings as create-topics.ps1. Safe to rerun.
set -e
kt() { /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 "$@"; }
create() {
  local topic=$1 partitions=$2
  shift 2
  kt --create --if-not-exists --topic "$topic" --partitions "$partitions" --replication-factor 1 "$@"
}

until kt --list > /dev/null 2>&1; do
  echo "waiting for Kafka"
  sleep 2
done

week=604800000
month=2592000000

create ais.raw 6 --config retention.ms=-1 --config compression.type=producer --config retention.bytes=5368709120
create ais.ingest.heartbeat 1 --config retention.ms=-1 --config compression.type=producer
for topic in ais.positions.clean ais.static.clean ais.quarantine ais.positions.enriched; do
  create "$topic" 6 --config retention.ms=$week
done
create events 6 --config retention.ms=$month
create ref.sanctions 1 --config cleanup.policy=compact
create ontology.vessels 6 --config cleanup.policy=compact
create ontology.identity 6 --config retention.ms=$month
