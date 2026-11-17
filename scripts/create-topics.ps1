# Creates the project's Kafka topics. Safe to rerun (--if-not-exists).
# Usage: .\scripts\create-topics.ps1   (Kafka must be running: docker compose up -d)

$Kafka     = "kafka"                              # container name from docker-compose.yml
$Tool      = "/opt/kafka/bin/kafka-topics.sh"     # Kafka CLI, inside the container
$Bootstrap = "localhost:9092"                     # "localhost" = the container itself

# ais.raw: system of record, every raw AIS message keyed by MMSI
docker exec $Kafka $Tool --bootstrap-server $Bootstrap `
  --create --if-not-exists --topic ais.raw `
  --partitions 6 --replication-factor 1 `
  --config retention.ms=-1 `
  --config compression.type=producer `
  --config retention.bytes=5368709120

# ais.ingest.heartbeat
docker exec $Kafka $Tool --bootstrap-server $Bootstrap `
  --create --if-not-exists --topic ais.ingest.heartbeat `
  --partitions 1 --replication-factor 1 `
  --config retention.ms=-1 `
  --config compression.type=producer
