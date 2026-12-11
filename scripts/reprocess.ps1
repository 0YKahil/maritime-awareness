# Rebuilds every derived topic from the recorded raw data: cancels the jobs, clears their output and offsets, then replays the cleaning job and the vessel job in order.
# Usage: .\scripts\reprocess.ps1
$Kafka  = "/opt/kafka/bin"
$Server = "localhost:9092"
$Derived = "ais.positions.clean", "ais.static.clean", "ais.quarantine", "ais.positions.enriched", "events", "ontology.vessels", "ontology.identity"

function Get-Jobs { (Invoke-RestMethod http://localhost:8081/jobs/overview).jobs }

function Get-Lag([string]$Group) {
    $lines = docker exec kafka "$Kafka/kafka-consumer-groups.sh" --bootstrap-server $Server --describe --group $Group 2>$null
    $lag = 0; $found = $false
    foreach ($line in $lines) {
        $cols = $line -split "\s+"
        if ($cols.Count -ge 6 -and $cols[5] -match "^\d+$") { $lag += [long]$cols[5]; $found = $true }
    }
    if ($found) { $lag } else { -1 }
}

function Wait-CaughtUp([string]$Group) {
    do {
        Start-Sleep -Seconds 10
        $lag = Get-Lag $Group
        Write-Host "  $Group lag: $lag"
    } while ($lag -lt 0 -or $lag -gt 2000)
}

$Finished = "CANCELED", "FINISHED", "FAILED"
foreach ($job in Get-Jobs | Where-Object { $_.state -notin $Finished }) {
    docker exec jobmanager flink cancel $job.jid 2>$null | Out-Null
}
while (Get-Jobs | Where-Object { $_.state -notin $Finished }) { Start-Sleep -Seconds 2 }

foreach ($group in "cleaning-job", "vessel-job", "vessel-job-ref") {
    docker exec kafka "$Kafka/kafka-consumer-groups.sh" --bootstrap-server $Server --delete --group $group 2>$null | Out-Null
}
foreach ($topic in $Derived) {
    docker exec kafka "$Kafka/kafka-topics.sh" --bootstrap-server $Server --delete --if-exists --topic $topic | Out-Null
}
do {
    Start-Sleep -Seconds 2
    $left = docker exec kafka "$Kafka/kafka-topics.sh" --bootstrap-server $Server --list | Where-Object { $_ -in $Derived }
} while ($left)
& "$PSScriptRoot\create-topics.ps1" 2>$null | Out-Null

Write-Host "Replaying the cleaning job"
& "$PSScriptRoot\submit-job.ps1" dev.maritime.flink.clean.CleaningJob 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Submitting the cleaning job failed" }
Wait-CaughtUp "cleaning-job"

Write-Host "Replaying the vessel job"
& "$PSScriptRoot\submit-job.ps1" dev.maritime.flink.vessel.VesselJob 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Submitting the vessel job failed" }
Wait-CaughtUp "vessel-job"
Write-Host "Done, both jobs are live"
