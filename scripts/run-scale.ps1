param(
    [int[]]$Stages = @(500, 1000, 2500, 5000),
    [int]$ObserveSeconds = 120,
    [int]$MembersPerGroup = 0,
    [switch]$NoPrometheus,
    [switch]$SkipBuild,
    [switch]$SkipSynthetic
)
$ErrorActionPreference = 'Stop'
$projectPath = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$resultsPath = Join-Path $projectPath ('test-results/scale-' + (Get-Date -Format 'yyyyMMdd-HHmmss'))
New-Item -ItemType Directory -Force -Path $resultsPath | Out-Null
$logPath = Join-Path $resultsPath 'run.log'
$compose = @('compose', '-f', 'deploy/scale/compose.yaml')
$monitoringActive = $false

function Write-RunLog([string]$Message) {
    $line = (Get-Date -Format o) + ' ' + $Message
    [IO.File]::AppendAllText($logPath, $line + "`n")
    Write-Host $line
}

function Invoke-Docker([string[]]$Arguments) {
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { $lines = @(& docker @Arguments 2>&1); $code = $LASTEXITCODE } finally { $ErrorActionPreference = $previous }
    foreach ($line in $lines) { Write-RunLog $line.ToString() }
    if ($code -ne 0) { throw "Docker command failed ($code): $($Arguments -join ' ')" }
}

function Save-Snapshot {
    $lines = @(& docker stats --no-stream --format '{{json .}}' 2>&1)
    foreach ($line in $lines) { [IO.File]::AppendAllText((Join-Path $resultsPath 'docker-stats.jsonl'), ('{"time":"' + (Get-Date -Format o) + '","stats":' + $line.ToString() + "}`n")) }
    $ids = @(& docker ps -aq --filter 'label=com.docker.compose.project=kaflag-scale')
    if ($ids.Count -gt 0) {
        $containers = (& docker inspect @ids | ConvertFrom-Json)
        foreach ($container in $containers) {
            if ($container.State.OOMKilled) { throw "Container OOM: $($container.Name)" }
            $expectedStop = -not $monitoringActive -and $container.State.ExitCode -eq 0 -and $container.Name -match 'exporter|load|prometheus|sampler'
            if ($container.State.Status -eq 'exited' -and $container.Name -notmatch 'provision|verify' -and -not $expectedStop) { throw "Container exited: $($container.Name) exit=$($container.State.ExitCode)" }
        }
    }
    $memory = @(& docker exec kaflag-scale-kafka1-1 cat /proc/meminfo)
    $availableLine = $memory | Where-Object { $_ -match '^MemAvailable:' }
    $totalSwapLine = $memory | Where-Object { $_ -match '^SwapTotal:' }
    $freeSwapLine = $memory | Where-Object { $_ -match '^SwapFree:' }
    $available = [long]([regex]::Match($availableLine, '\d+').Value)
    $swapUsed = [long]([regex]::Match($totalSwapLine, '\d+').Value) - [long]([regex]::Match($freeSwapLine, '\d+').Value)
    $freeHost = (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory
    $freeDisk = (Get-CimInstance Win32_LogicalDisk -Filter "DeviceID='C:'").FreeSpace
    Write-RunLog "Guard: Linux available=$([math]::Round($available/1024)) MiB swap used=$([math]::Round($swapUsed/1024)) MiB Windows free=$([math]::Round($freeHost/1024)) MiB"
    if ($available -lt 786432 -or $swapUsed -gt 524288 -or $freeHost -lt 524288 -or $freeDisk -lt 20GB) { throw 'Resource guard reached; full target not established.' }
}

function Run-Tool([string]$Name, [string[]]$Arguments) {
    Invoke-Docker (@('run', '-d', '--name', $Name, '--label', 'com.docker.compose.project=kaflag-scale', '--network', 'kaflag-scale_default', '--memory', '512m', '--env', 'GOMEMLIMIT=384MiB', '--mount', "type=bind,source=$projectPath,target=/workspace,readonly", '--workdir', '/workspace', 'golang:1.26.12', '/workspace/.cache/scale/bin/kaflag-scale') + $Arguments)
    try {
        do {
            Start-Sleep -Seconds 5
            $state = (& docker inspect --format '{{json .State}}' $Name | ConvertFrom-Json)
            if ($state.Status -eq 'exited') { break }
            Save-Snapshot
            Invoke-Docker @('logs', '--tail', '1', $Name)
        } while ($true)
        $previous = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        try { & docker logs $Name 2>&1 | ForEach-Object { Write-RunLog $_.ToString() } } finally { $ErrorActionPreference = $previous }
        if ($state.ExitCode -ne 0) { throw "$Name exited with code $($state.ExitCode)" }
    } finally {
        $previous = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        & docker logs $Name 2>&1 | ForEach-Object { [IO.File]::AppendAllText((Join-Path $resultsPath ($Name + '.log')), $_.ToString() + "`n") }
        & docker rm -f $Name | Out-Null
        $ErrorActionPreference = $previous
    }
}

function Save-Prometheus([int]$Stage) {
    $queries = [ordered]@{
        rss = 'process_resident_memory_bytes{job="kaflag-scale"}'
        cpu = 'rate(process_cpu_seconds_total{job="kaflag-scale"}[1m])'
        poll = 'kaflag_scrape_duration_seconds'
        poll_p95_sampled = 'quantile_over_time(0.95,kaflag_scrape_duration_seconds[1m])'
        errors = 'kaflag_scrape_errors_total'
        up = 'up{job="kaflag-scale"}'
        samples = 'scrape_samples_scraped{job="kaflag-scale"}'
        http = 'scrape_duration_seconds{job="kaflag-scale"}'
        writes = 'sum(rate(kaflag_scale_writes_total[1m]))'
        reads = 'sum(rate(kaflag_scale_reads_total[1m]))'
        workload_errors = 'sum(kaflag_scale_errors_total)'
    }
    $record = [ordered]@{ time = (Get-Date -Format o); topics = $Stage }
    foreach ($name in $queries.Keys) {
        $response = Invoke-RestMethod ('http://localhost:9090/api/v1/query?query=' + [uri]::EscapeDataString($queries[$name])) -TimeoutSec 15
        if ($response.status -ne 'success') { throw "Prometheus query failed: $name" }
        $record[$name] = $response.data.result
    }
    [IO.File]::AppendAllText((Join-Path $resultsPath 'metrics.jsonl'), (($record | ConvertTo-Json -Depth 10 -Compress) + "`n"))
}

Push-Location $projectPath
try {
    Write-RunLog 'Scale target: 5 clusters; 5000 topics; 105750 partitions; 200 disjoint groups; 2000 clients at the final stage; 2000 writes/s total; 128-byte records; replication factor 1.'
    $sourceState = @(& git status --short)
    [IO.File]::WriteAllLines((Join-Path $resultsPath 'git-status.txt'), [string[]]$sourceState)
    Invoke-Docker @('version')
    Invoke-Docker ($compose + @('config', '--quiet'))
    $mounts = @('run', '--rm', '--memory', '2g', '--mount', "type=bind,source=$projectPath,target=/workspace", '--mount', 'type=volume,source=kaflag-dev-go-mod,target=/go/pkg/mod', '--mount', 'type=volume,source=kaflag-dev-go-build,target=/root/.cache/go-build', '--workdir', '/workspace', 'golang:1.26.12', 'sh', '-c')
    if (-not $SkipBuild) { Invoke-Docker ($mounts + @('go test ./internal/scaletest ./cmd/kaflag-scale && mkdir -p .cache/scale/bin && CGO_ENABLED=0 go build -trimpath -o .cache/scale/bin/kaflag ./cmd/kaflag && CGO_ENABLED=0 go build -trimpath -o .cache/scale/bin/kaflag-scale ./cmd/kaflag-scale')) }
    if (-not $SkipSynthetic) { Invoke-Docker ($mounts + @('KAFLAG_SCALE_SYNTHETIC=true go test ./internal/collector -run TestSuperscalePipeline -v -count 1 -timeout 5m')) }
    Invoke-Docker ($compose + @('up', '-d', 'kafka1', 'kafka2', 'kafka3', 'kafka4', 'kafka5'))
    Start-Sleep -Seconds 10
    foreach ($stage in $Stages) {
        Write-RunLog "Starting stage: $stage topics"
        $env:SCALE_TOPICS = "$stage"
        $env:SCALE_MEMBERS = "$([math]::Max(1, [int]($stage/500)))"
        if ($MembersPerGroup -gt 0) { $env:SCALE_MEMBERS = "$MembersPerGroup" }
        Save-Snapshot
        Run-Tool "kaflag-scale-provision-$stage" @('-mode', 'provision', '-topics', "$stage", '-duration', '30m')
        $monitor = if ($NoPrometheus) { 'sampler' } else { 'prometheus' }
        Invoke-Docker ($compose + @('up', '-d', '--force-recreate', 'exporter', 'load', $monitor))
        $monitoringActive = $true
        $deadline = (Get-Date).AddSeconds($ObserveSeconds)
        do {
            Start-Sleep -Seconds 10
            Save-Snapshot
            $status = Invoke-RestMethod 'http://localhost:8001/status' -TimeoutSec 15
            $json = $status | ConvertTo-Json -Depth 5 -Compress
            Write-RunLog "Workload: $json"
            [IO.File]::AppendAllText((Join-Path $resultsPath "stage-$stage-status.jsonl"), $json + "`n")
            if (($status | Measure-Object -Property errors -Sum).Sum -gt 0) { throw 'Workload reported errors.' }
            if (-not $NoPrometheus) { Save-Prometheus $stage }
        } while ((Get-Date) -lt $deadline)
        Run-Tool "kaflag-scale-verify-$stage" @('-mode', 'verify', '-topics', "$stage", '-members-per-group', $env:SCALE_MEMBERS, '-duration', '3m')
        if (-not $NoPrometheus) {
        $health = Invoke-RestMethod ('http://localhost:9090/api/v1/query?query=' + [uri]::EscapeDataString('up{job="kaflag-scale"}')) -TimeoutSec 15
        if ($health.data.result.Count -ne 1 -or $health.data.result[0].value[1] -ne '1') { throw 'Prometheus exporter scrape is unhealthy.' }
        $errors = Invoke-RestMethod ('http://localhost:9090/api/v1/query?query=' + [uri]::EscapeDataString('sum(kaflag_scrape_errors_total)')) -TimeoutSec 15
        if ($errors.data.result.Count -ne 1 -or [double]$errors.data.result[0].value[1] -gt 0) { throw 'Exporter collection errors occurred.' }
        } else {
            $samplesPath = Join-Path $resultsPath "stage-$stage-streamed.jsonl"
            & docker compose -f deploy/scale/compose.yaml logs --no-color --no-log-prefix sampler | Set-Content -LiteralPath $samplesPath -Encoding UTF8
            $samples = @(Get-Content -LiteralPath $samplesPath | Where-Object { $_.StartsWith('{') } | ForEach-Object { $_ | ConvertFrom-Json })
            $latest = @($samples | Where-Object kind -eq 'streamed_scrape')[-1]
            if ($null -eq $latest) { throw 'No complete streamed metrics scrape.' }
            $healthy = @($latest.values.PSObject.Properties | Where-Object { $_.Name.StartsWith('kaflag_cluster_up{') -and $_.Value -eq 1 })
            if ($healthy.Count -ne 5) { throw 'Streamed scrape has unhealthy clusters.' }
            Write-RunLog "Streamed metrics: samples=$($latest.samples) HTTP=$($latest.http_ms) ms bytes=$($latest.http_bytes)"
        }
        # Stop the reader first. Check exit codes even on the last stage,
        # before Compose removes the containers and their status.
        $monitoringActive = $false
        Invoke-Docker ($compose + @('stop', '-t', '45', $monitor, 'load'))
        Invoke-Docker ($compose + @('stop', '-t', '45', 'exporter'))
        Save-Snapshot
        Write-RunLog "PASS stage: $stage topics"
    }
    Write-RunLog 'PASS: all requested real-Kafka scale stages completed.'
} catch {
    Write-RunLog ('STOP: ' + $_.Exception.Message)
    throw
} finally {
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    & docker compose -f deploy/scale/compose.yaml logs --no-color --no-log-prefix sampler 2>&1 | ForEach-Object { [IO.File]::AppendAllText((Join-Path $resultsPath 'streamed-scrapes.jsonl'), $_.ToString() + "`n") }
    & docker compose -f deploy/scale/compose.yaml logs --no-color --tail 200 2>&1 | ForEach-Object { [IO.File]::AppendAllText((Join-Path $resultsPath 'container-logs.txt'), $_.ToString() + "`n") }
    & docker compose -f deploy/scale/compose.yaml ps --all --format json | Set-Content -LiteralPath (Join-Path $resultsPath 'final-containers.json') -Encoding UTF8
    & docker system df | Set-Content -LiteralPath (Join-Path $resultsPath 'docker-disk.txt') -Encoding UTF8
    & docker compose -f deploy/scale/compose.yaml --profile stream down --volumes --remove-orphans 2>&1 | ForEach-Object { Write-Host $_.ToString() }
    $ErrorActionPreference = $previous
    Remove-Item Env:SCALE_TOPICS,Env:SCALE_MEMBERS -ErrorAction SilentlyContinue
    Write-Host "Scale results: $resultsPath"
    Pop-Location
}
