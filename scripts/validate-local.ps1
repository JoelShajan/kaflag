$ErrorActionPreference = 'Stop'
$projectPath = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$resultsPath = Join-Path $projectPath 'test-results'
New-Item -ItemType Directory -Force -Path $resultsPath | Out-Null
$logPath = Join-Path $resultsPath 'local-validation.log'
[IO.File]::WriteAllText($logPath, ("Validation started: " + (Get-Date -Format o) + "`n"))
$goImage = 'golang:1.26.12'

function Write-ValidationLog([string]$Message) {
    [IO.File]::AppendAllText($logPath, $Message + "`n")
}

function Invoke-DockerStep([string]$Title, [string[]]$Arguments) {
    $heading = "`n$Title"
    Write-Host $heading
    Write-ValidationLog $heading
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        & docker @Arguments 2>&1 | ForEach-Object { $line = $_.ToString(); Write-Output $line; Write-ValidationLog $line }
        $code = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previousPreference
    }
    if ($code -ne 0) { throw "$Title failed with exit code $code. See $logPath" }
}

function Invoke-GoStep([string]$Title, [string]$Command, [string[]]$ExtraArguments = @()) {
    $arguments = @(
        'run', '--rm',
        '--mount', "type=bind,source=$projectPath,target=/workspace",
        '--mount', 'type=volume,source=kaflag-dev-go-mod,target=/go/pkg/mod',
        '--mount', 'type=volume,source=kaflag-dev-go-build,target=/root/.cache/go-build',
        '--workdir', '/workspace',
        '--env', 'GOTOOLCHAIN=local',
        '--env', 'GOTELEMETRY=off'
    )
    $arguments += $ExtraArguments
    $arguments += @($goImage, 'bash', '-c', $Command)
    Invoke-DockerStep $Title $arguments
}

Push-Location $projectPath
try {
    Invoke-DockerStep 'Docker engine' @('version')
    Invoke-DockerStep 'Compose configuration' @('compose', '--profile', 'demo', '--profile', 'security', 'config', '--quiet')
    Invoke-GoStep 'Dependencies, vet, race tests and build' 'go mod tidy && go vet ./... && go test -race -coverprofile=test-results/coverage.out -timeout 5m ./... && go build -trimpath -o test-results/kaflag ./cmd/kaflag && ./test-results/kaflag -check-config -config deploy/kubernetes/config.yaml'
    Invoke-GoStep 'Estimator and cached scrape benchmarks' 'go test ./internal/collector -run "^$" -bench . -benchmem -count 3'
    Invoke-GoStep 'Disposable TLS certificates' 'go run ./cmd/kaflag-testcerts'
    Invoke-DockerStep 'Start Kafka broker' @('compose', 'up', '-d', '--wait', 'kafka')
    Invoke-DockerStep 'Load regenerated test certificates' @('compose', '--profile', 'security', 'up', '-d', '--wait', '--force-recreate', 'kafka-secure')
    $integrationArguments = @(
        '--network', 'kaflag_default',
        '--env', 'KAFLAG_TEST_BROKERS=kafka:9092',
        '--env', 'KAFLAG_TEST_KIP848=true',
        '--env', 'KAFLAG_TEST_SECURE_BROKERS=kafka-secure:19095',
        '--env', 'KAFLAG_TEST_CERTS=/workspace/.cache/kafka-tls'
    )
    Invoke-GoStep 'Real Kafka and authentication scenarios' 'go test -tags integration -race -v -timeout 10m ./tests/integration' $integrationArguments
    Invoke-GoStep 'Real Kafka performance benchmarks' 'go test -tags integration ./tests/integration -run "^$" -bench . -benchmem -benchtime 10x -count 3 -timeout 10m' $integrationArguments
    Invoke-DockerStep 'Build and start dashboard workload' @('compose', '--profile', 'demo', 'up', '-d', '--build')
    Invoke-DockerStep 'Prometheus configuration' @('compose', 'exec', '-T', 'prometheus', 'promtool', 'check', 'config', '/etc/prometheus/prometheus.yaml')
    Invoke-DockerStep 'Prometheus alerts' @('compose', 'exec', '-T', 'prometheus', 'promtool', 'check', 'rules', '/etc/prometheus/alerts.yaml')
    Invoke-GoStep 'Verify emitted lag against real writes and reads' 'go run ./cmd/kaflag-verify -duration 90s -prometheus http://prometheus:9090 -load http://load:8001' @('--network', 'kaflag_default')
    Write-ValidationLog 'PASS: local checks completed. See docs/open-source-release.md for the remaining release checks.'
    Write-Host "`nValidation completed. Dashboard: http://localhost:3000/d/kaflag-overview"
} catch {
    Write-ValidationLog ("FAIL: " + $_.Exception.Message)
    throw
} finally {
    Write-ValidationLog ("Validation ended: " + (Get-Date -Format o))
    Write-Host "Results: $logPath"
    Pop-Location
}
