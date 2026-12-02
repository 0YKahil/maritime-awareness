# Creates the project's Kafka topics. Safe to rerun.

$Kafka     = "kafka"
$Tool      = "/opt/kafka/bin/kafka-topics.sh"
$Bootstrap = "localhost:9092"
$SevenDays = 604800000
$ThirtyDays = 2592000000

docker exec $Kafka $Tool --bootstrap-server $Bootstrap `
  --create --if-not-exists --topic ais.raw `
  --partitions 6 --replication-factor 1 `
  --config retention.ms=-1 `
  --config compression.type=producer `
  --config retention.bytes=5368709120

docker exec $Kafka $Tool --bootstrap-server $Bootstrap `
  --create --if-not-exists --topic ais.ingest.heartbeat `
  --partitions 1 --replication-factor 1 `
  --config retention.ms=-1 `
  --config compression.type=producer

foreach ($topic in "ais.positions.clean", "ais.static.clean", "ais.quarantine", "ais.positions.enriched") {
  docker exec $Kafka $Tool --bootstrap-server $Bootstrap `
    --create --if-not-exists --topic $topic `
    --partitions 6 --replication-factor 1 `
    --config retention.ms=$SevenDays
}

docker exec $Kafka $Tool --bootstrap-server $Bootstrap `
  --create --if-not-exists --topic events `
  --partitions 6 --replication-factor 1 `
  --config retention.ms=$ThirtyDays

docker exec $Kafka $Tool --bootstrap-server $Bootstrap `
  --create --if-not-exists --topic ref.sanctions `
  --partitions 1 --replication-factor 1 `
  --config cleanup.policy=compact

docker exec $Kafka $Tool --bootstrap-server $Bootstrap `
  --create --if-not-exists --topic ontology.vessels `
  --partitions 6 --replication-factor 1 `
  --config cleanup.policy=compact

docker exec $Kafka $Tool --bootstrap-server $Bootstrap `
  --create --if-not-exists --topic ontology.identity `
  --partitions 6 --replication-factor 1 `
  --config retention.ms=$ThirtyDays
