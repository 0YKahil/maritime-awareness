# Builds the Flink fat jar and submits a job to the Docker cluster.
# Usage: .\scripts\submit-job.ps1 dev.maritime.flink.clean.CleaningJob [extra job args]
param(
    [Parameter(Mandatory = $true)][string]$JobClass,
    [Parameter(ValueFromRemainingArguments = $true)][string[]]$JobArgs
)

& "$PSScriptRoot\..\gradlew.bat" -p "$PSScriptRoot\.." :flink-jobs:shadowJar -q
if ($LASTEXITCODE -ne 0) { exit 1 }

docker exec jobmanager flink run -d -c $JobClass /jobs/flink-jobs-1.0-SNAPSHOT-all.jar --bootstrap-servers kafka:19092 --config-dir /config @JobArgs
