# Testing and operations

If a dashboard reading looks wrong, start with the
[first poll checks](setup.md#verify-the-connection). If the exporter is
healthy but the numbers still disagree, use the
[fixed-offset test](#test-lag-accuracy) on a disposable broker. The
[validation record](validation.md) shows what we observed in earlier runs.

## Local validation

Run the commands from the repository root. Use Go 1.26.12 or later.
The race detector needs cgo and a supported C compiler. Docker tests use
Linux containers. Use a disposable broker for all integration tests.
The tests write records, change commits and delete test topics and groups.

```sh
gofmt -l cmd internal tests main.go
go mod tidy -diff
go vet -tags integration,accuracy ./...
go test -race -count=1 -cover ./...
go test ./internal/collector -run '^$' -fuzz FuzzTimeline -fuzztime 20s
```

The formatting and module checks print differences without editing files.
The unit suite includes the [Prometheus contract](metrics.md#verify-the-contract)
and tests that receive OTLP data over HTTP and gRPC.

On Windows, `.\scripts\validate-local.ps1` runs Go inside Docker. It runs
`go mod tidy`, which can change `go.mod` and `go.sum`. It runs tests and
benchmarks, starts the demo and runs the workload verifier. It leaves the
services running and writes `test-results/local-validation.log`. The script
uses the default Compose network and assumes a Kafka 4.x broker. Use the
separate accuracy test below to check partition values.

## Kafka integration tests

Use one broker version at a time. Port 19092 must be free. The security
profile also needs port 19094. The following commands use the default
Kafka 4.1.2 image.

On a host with Make and a C compiler, run `make integration`.
Run `make integration-bench` for the snapshot benchmarks.

For PowerShell, use the following commands. Omit `-race` if your host has
no supported C compiler.

```powershell
docker compose up -d --wait kafka
$env:KAFLAG_TEST_BROKERS = 'localhost:19092'
$env:KAFLAG_TEST_KIP848 = 'true'
go test -tags integration -race -count=1 -v -timeout 10m ./tests/integration
go test -tags integration -run '^$' -bench BenchmarkKafkaSnapshot -benchmem -benchtime 10x -count 3 -timeout 10m ./tests/integration
```

To test Kafka 3.9.1, first remove the local broker with `docker compose down`.
Set `KAFKA_VERSION=3.9.1` in your shell before starting Compose. Set
`KAFLAG_TEST_KIP848=false` for the test. On a Make command line, pass
`KAFLAG_TEST_KIP848=false` to override the default. Clear both variables
after the run. Use a separate data directory for each broker version.

The tests check the group type in Kafka's ListGroups response. The 3.9.1
run skips the KIP-848 case. Both versions run checks for classic groups,
missing commits, resets, deletion, retention, filters and transactional
isolation. The security test skips if `KAFLAG_TEST_SECURE_BROKERS` is unset.

## SASL and mutual TLS

The security profile uses SASL/PLAIN over TLS. Both broker listeners require
a client certificate. The generator creates a test CA and separate broker
and client credentials. They expire after seven days. Use them only in the
local test environment.

```powershell
go run ./cmd/kaflag-testcerts
docker compose --profile security up -d --wait --force-recreate kafka-secure
$env:KAFLAG_TEST_SECURE_BROKERS = 'localhost:19094'
$env:KAFLAG_TEST_CERTS = (Resolve-Path .cache/kafka-tls).Path
go test -tags integration -count=1 -v ./tests/integration -run TestSASLAndMutualTLS
```

The test checks a valid connection before and after three failed connections.
It omits the client certificate, gives an incorrect password and omits trust
in the test CA. Recreate the broker each time you regenerate the credentials.

Stop the test and demo services before the next procedure.

```sh
docker compose --profile demo --profile security down
```

## Test lag accuracy

Run `make accuracy` with ports 19092 and 8000 free. This command uses the
`kaflag-accuracy` Compose project. It starts Kafka and Kaflag and removes
the containers when the command exits. Use the default Kafka 4.1.2 image.

Use these commands in PowerShell.

```powershell
$stack = @('-p', 'kaflag-accuracy', '-f', 'compose.yaml', '-f', 'tests/accuracy/compose.yaml')
$previous = $env:KAFLAG_TEST_BROKERS
try {
    docker compose @stack up -d --build --wait kafka kaflag
    if ($LASTEXITCODE) { throw 'Could not start the test services' }
    $env:KAFLAG_TEST_BROKERS = 'localhost:19092'
    go test -tags 'integration,accuracy' -count=1 -v -run '^TestLagAccuracy$' -timeout 4m ./tests/integration
    if ($LASTEXITCODE) { throw 'Lag accuracy test failed' }
} finally {
    $env:KAFLAG_TEST_BROKERS = $previous
    docker compose @stack down
}
```

The [accuracy test](../tests/integration/accuracy_test.go) writes known batches
and sets fixed commits. It reads Kafka's commits and end offsets before and
after checking `/metrics`. It waits for one sample per expected partition.
It checks the commit, end offset and offset lag. It also checks member
presence, group and topic sums, and the maximum offset lag.

The idle group has three partitions. Its five cases cover backlog, a backward
reset, catch-up, commits beyond the end and a burst after inactivity. The active
group has six partitions and holds its commits fixed during the check.

The [test configuration](../tests/accuracy/compose.yaml) sets a three-second
poll interval. The test samples a burst eight seconds after the commits.
For the midpoint of that batch it permits an estimate from five seconds
below to two seconds above the elapsed time. This allowance includes one
cached poll, interpolation and scheduling variation. Use separate workloads
to measure error across different write rates.

## Check recovery

Start the [local demo](setup.md#try-the-dashboard) and wait for
`/readyz` to return HTTP 200. Pick a group that appears in `/metrics`
so you can check that its lag disappears during the outage and returns
after recovery.

1. Run `docker compose stop kafka`.
2. Wait for a failed poll. Check for `kaflag_cluster_up` equal to 0, an increase
   in `kaflag_scrape_errors_total` and HTTP 503 on `/readyz`. The process
   should still return HTTP 200 on `/healthz`. The affected cluster's lag
   series should disappear from the next scrape.
3. Run `docker compose up -d --wait kafka`. Wait for a successful poll.
   Confirm that readiness and the expected metrics return. Check the load
   process separately. Restart it if it stopped during the outage.

### Automated failover and cluster isolation

With Docker running and loopback ports 29101–29104 free, run this from
the repository root in a POSIX shell. On PowerShell, set
`$env:KAFLAG_TEST_RECOVERY = 'true'` before running the Go command.

```sh
KAFLAG_TEST_RECOVERY=true go test -tags integration -count=1 -v -timeout 8m -run '^TestBrokerRecovery$' ./tests/integration
```

The [test](../tests/integration/recovery_test.go) creates its own Compose
project with a three-broker Kafka 4.1.2 quorum and an independent broker.
Both clusters have the same topic and group names. It stops the group's
coordinator and verifies a different broker takes over. It then stops the
independent broker, checks that only its lag disappears and restarts it.
Changed commits prove the exporter polled again. The test checks the
collector's readiness and Prometheus samples and removes the project
on exit. Its log times start after each commit, excluding broker election
and startup. Use the demo above to check the HTTP endpoints separately.

## Performance and soak tests

Use the [benchmark procedure](performance.md) and [scale test plan](scale-test-plan.md).
Record the broker version, cluster and group counts, partition layout, record
size and rate, poll interval and scrape interval. Measure poll and scrape
latency separately. Track CPU use, resident memory, goroutines, broker
request rates, errors and missing series over time.

For a sustained run, include changes in throughput, idle periods, consumer
restarts and topic deletion. Check recovery and memory use after each event.
Test shutdown during a large scrape. Set resource limits from measurements
on the intended workload.

## Deployment checks

1. Render the [Kubernetes example](setup.md#prepare-a-kubernetes-deployment).
   Review credentials, image digest, namespace and memory limit. Test that
   the container user can read the mounted certificate files.
2. Restrict access to the HTTP port. The Service publishes unready addresses
   so monitoring can still read poll failures.
3. Start with one replica per set of clusters. Each replica polls Kafka and
   keeps its own history. If you run several replicas, configure deduplication
   before you aggregate lag.
4. Check group coverage, lag, alert rules and scrape times with a known
   workload. Check broker restarts and rebalances before you expand the rollout.
5. Keep the previous image and configuration for rollback. Each restart
   clears the time-lag history.
