#!/bin/bash
# Submits the Flink jobs from inside Docker, skipping any that are already running.
set -e

until running=$(flink list -r -m jobmanager:8081 2>/dev/null); do
  echo "waiting for Flink"
  sleep 2
done

submit() {
  if grep -q " $1 (" <<< "$running"; then
    echo "$1 is already running"
    return
  fi
  flink run -d -m jobmanager:8081 -c "$2" /jobs/flink-jobs.jar --bootstrap-servers kafka:19092 --config-dir /config
}

submit cleaning-job dev.maritime.flink.clean.CleaningJob
submit vessel-job dev.maritime.flink.vessel.VesselJob
