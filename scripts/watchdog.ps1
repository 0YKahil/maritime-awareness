# Keeps Docker services and the ingestor running, restarting the ingestor when it dies or stops writing to Kafka.
param([int]$StallMinutes = 5, [int]$CheckSeconds = 60)

$root = Resolve-Path "$PSScriptRoot\.."
$bat = "$root\ingestor\build\install\ingestor\bin\ingestor.bat"
$logDir = "$root\logs"
New-Item -ItemType Directory -Force $logDir | Out-Null
$log = "$logDir\watchdog.log"

function Write-Log($msg) { "$(Get-Date -Format s) $msg" | Add-Content $log }

function Get-Ingestor {
    Get-CimInstance Win32_Process -Filter "name='java.exe'" | Where-Object { $_.CommandLine -like '*IngestorMain*' }
}

function Start-Ingestor {
    if (-not (Test-Path $bat)) {
        & "$root\gradlew.bat" -p $root -q :ingestor:installDist
    }
    $out = "$logDir\ingestor-$(Get-Date -Format yyyyMMdd-HHmmss)"
    Start-Process $bat -ArgumentList '--region', 'gulf-of-finland' -WindowStyle Hidden -WorkingDirectory $root `
        -RedirectStandardOutput "$out.log" -RedirectStandardError "$out.err.log"
    Write-Log "started ingestor, output in $out.log"
}

function Stop-Ingestor {
    Get-Ingestor | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
}

function Get-RawOffset {
    $lines = docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic ais.raw 2>$null
    if ($LASTEXITCODE -ne 0 -or -not $lines) { return $null }
    ($lines | ForEach-Object { [long]($_ -split ':')[-1] } | Measure-Object -Sum).Sum
}

Write-Log "watchdog started"
$lastOffset = $null
$lastProgress = Get-Date

while ($true) {
    try {
        $running = docker ps --format '{{.Names}}' 2>$null
        if ($LASTEXITCODE -ne 0) {
            Write-Log "docker not reachable"
        } elseif (@('kafka', 'jobmanager', 'taskmanager') | Where-Object { $running -notcontains $_ }) {
            Write-Log "containers missing, running docker compose up -d"
            docker compose -f "$root\docker-compose.yml" up -d kafka jobmanager taskmanager 2>$null | Out-Null
        }

        if (-not (Get-Ingestor)) {
            Write-Log "ingestor not running"
            Start-Ingestor
            $lastProgress = Get-Date
        }

        $offset = Get-RawOffset
        if ($null -ne $offset -and $offset -ne $lastOffset) {
            $lastOffset = $offset
            $lastProgress = Get-Date
        } elseif (((Get-Date) - $lastProgress).TotalMinutes -ge $StallMinutes) {
            Write-Log "no new raw records for $StallMinutes min, restarting ingestor"
            Stop-Ingestor
            Start-Sleep 5
            Start-Ingestor
            $lastProgress = Get-Date
        }
    } catch {
        Write-Log "error: $_"
    }
    Start-Sleep $CheckSeconds
}
