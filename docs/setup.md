# Set up Kaflag

If you want to see lag change as a consumer falls behind, start with the
[local demo](#try-the-dashboard). It includes its own broker. If you already
have a Kafka cluster, you can [download Kaflag](#install-a-release) without
cloning the repository.

The demo and source commands assume you’re in the directory containing
`compose.yaml`. All examples use port 8000. Stop one setup before starting
another on that port.

| Goal | What you need |
| --- | --- |
| [Try the dashboard](#try-the-dashboard) | Docker with Linux containers and Docker Compose with `--wait` support |
| [Install a release](#install-a-release) | A release archive or a published container image and a reachable Kafka broker |
| [Run from source](#run-from-source) | Go 1.26.12 or later and a Kafka broker |
| [Run a container](#run-a-container) | Docker and a Kafka broker reachable from the container |
| [Prepare a Kubernetes deployment](#prepare-a-kubernetes-deployment) | An image in your registry, cluster settings and `kubectl` with Kustomize |

The first build needs access to the Go module cache or a module proxy.
Docker also needs access to the images in the [Dockerfile](../Dockerfile)
and [Compose file](../compose.yaml).

## Install a release

[Preview 2](https://github.com/JoelShajan/kaflag/releases/tag/v0.1.0-preview.2)
includes a binary for each platform below. If you use Docker on Linux
amd64 or arm64, you can [pull the image directly](#use-the-release-image).
For a newer [release](https://github.com/JoelShajan/kaflag/releases),
substitute its exact tag throughout and use its own checksum file and digest.
To test the 1.0 candidate, see the [upgrade guide](release.md).

### Download an archive

Download `SHA256SUMS` and the file for your machine. Choose `amd64` for
Intel or AMD x86-64 and `arm64` for Apple silicon or 64-bit ARM.

| System | File ending |
| --- | --- |
| Linux | `linux_amd64.tar.gz` or `linux_arm64.tar.gz` |
| macOS | `darwin_amd64.tar.gz` or `darwin_arm64.tar.gz` |
| Windows | `windows_amd64.zip` |

On Linux or macOS, set `name` to match the downloaded file without
`.tar.gz`. Run these commands in the download directory. Stop if the
checksum check fails or does not print `OK`.

```sh
name=kaflag_v0.1.0-preview.2_linux_amd64
grep -F "  $name.tar.gz" SHA256SUMS | shasum -a 256 -c -
tar -xzf "$name.tar.gz"
cd "$name"
./kaflag -version
```

On Windows, use PowerShell.

```powershell
$name = "kaflag_v0.1.0-preview.2_windows_amd64"
$hash = (Get-FileHash "$name.zip" -Algorithm SHA256).Hash
if ((Get-Content SHA256SUMS) -notcontains "$hash  $name.zip") { throw "Checksum mismatch" }
Expand-Archive "$name.zip" -DestinationPath .
Set-Location $name
.\kaflag.exe -version
```

Compare the version and revision with the release notes. Save a copy of
`config.example.yaml` as `config.yaml`. Set the broker addresses and change
`server.host` to `127.0.0.1` for local access. See
[configuration](configuration.md) for authentication. Validate the file,
then start Kaflag. On Windows use `.\kaflag.exe` in both commands.

```sh
./kaflag -config config.yaml -check-config
./kaflag -config config.yaml
```

[Verify the connection](#verify-the-connection) after the first poll.

### Use the release image

Pull the image and check its version. Docker selects the Linux amd64
or arm64 image for the current machine.

```sh
docker pull ghcr.io/joelshajan/kaflag:v0.1.0-preview.2
docker run --rm ghcr.io/joelshajan/kaflag:v0.1.0-preview.2 -version
```

Compare the digest from `docker pull` with the
[release notes](https://github.com/JoelShajan/kaflag/releases/tag/v0.1.0-preview.2).
For an offline install, download `SHA256SUMS` and either
`kaflag-image-amd64.tar` or `kaflag-image-arm64.tar`. Check the file
against the checksum list after you copy it over. The saved image has an
architecture suffix. For example, on ARM64 use these commands to load it
and give it the same local tag as the examples below.

```sh
docker load -i kaflag-image-arm64.tar
docker tag ghcr.io/joelshajan/kaflag:v0.1.0-preview.2-arm64 ghcr.io/joelshajan/kaflag:v0.1.0-preview.2
```

For a plaintext broker, replace the example address with one the container
can reach. This command works in PowerShell and a POSIX shell.

```sh
docker run --rm -p 127.0.0.1:8000:8000 -e KAFKA_BROKERS=kafka.example.org:9092 ghcr.io/joelshajan/kaflag:v0.1.0-preview.2
```

[Check the first poll](#verify-the-connection) from another terminal.
For a secured broker or multiple clusters, [mount your configuration](#run-a-container).
Skip the local build and use `ghcr.io/joelshajan/kaflag:v0.1.0-preview.2`
where the commands use `kaflag:dev`.

## Try the dashboard

Docker Compose starts a local broker and generates traffic for one consumer
group. The included Grafana dashboard reads from Prometheus. Keep the demo
on your machine because Grafana allows anonymous viewing and the workload
control API has no login.

1. Check that Docker is running. Make sure ports 19092, 8000, 8001, 9090 and
   3000 are free on the host.

   ```sh
   docker version
   docker compose version
   ```

2. Start the services and check their status.

   ```sh
   docker compose --profile demo up -d --build --wait
   docker compose --profile demo ps
   ```

3. Open [readiness](http://localhost:8000/readyz). Wait for
   `{"status":"ready"}`. The first Kafka poll can finish after the containers start.
4. Open [Grafana](http://localhost:3000/d/kaflag-overview). Watch the write
   rate and the committed read rate for a minute. When the consumer slows
   down, watch lag grow. Its quota changes every 30 seconds. The poll and scrape intervals are five seconds.
5. Open [Prometheus](http://localhost:9090) and run this query.

   ```promql
   kafka_consumergroup_group_sum_lag{cluster_name="local",group="kaflag-demo-consumer"}
   ```

   Expect one series after the group commits offsets. A value of zero means
   the group has caught up with the observed partition ends.

6. If you have Go, run the optional workload check.

   ```sh
   go run ./cmd/kaflag-verify -duration 90s
   ```

   Allow up to 30 seconds for the first successful scrape and a known
   group lag. Then the 90-second check looks for traffic and backlog.
   It pauses the workload, compares
   the exported topic total with the workload offsets, and asks the workload
   to resume. A successful run prints `PASS`. For a separate check of each
   partition, see [Test lag accuracy](operations.md#test-lag-accuracy).

7. Stop the demo.

   ```sh
   docker compose --profile demo down
   ```

   Compose removes the broker container. Treat its data as temporary.
   Named volumes retain Grafana and Prometheus data. Add `-v` only if you
   want to remove those volumes too.

## Run from source

### 1. Select a broker

For a disposable local broker, run `docker compose up -d --wait kafka`.
Use `localhost:19092` from the host. A new broker has no application traffic.
Use the dashboard setup if you want sample data.

For an existing cluster, get the broker addresses and credentials from the
cluster administrator. The host must also reach the addresses that Kafka
advertises. See [Kafka access](../SECURITY.md#kafka-access).

### 2. Create the configuration

Save this example as `config.yaml` in the repository root. Change `name` and
`bootstrap_brokers` for your cluster. This example uses a local plaintext broker.

```yaml
server:
  host: 127.0.0.1
  port: 8000
clusters:
  - name: local
    bootstrap_brokers: ["localhost:19092"]
```

The [full example](../config.example.yaml) includes filters and OTLP settings.
It binds to all network interfaces. Keep `127.0.0.1` for access from this
host only. Use the [configuration reference](configuration.md) for SASL,
TLS, client certificates and multiple clusters.

For Confluent Cloud, see [confluent.example.yaml](../confluent.example.yaml).
Set `CONFLUENT_BOOTSTRAP_SERVER`, `CONFLUENT_API_KEY` and
`CONFLUENT_API_SECRET` in the process environment. Check that `KAFKA_BROKERS`
does not override the intended destination. Use `-config confluent.example.yaml`
in both commands below that read a configuration file.

### 3. Build, validate and start

Use these commands on Linux or macOS.

```sh
go build -trimpath -o bin/kaflag ./cmd/kaflag
./bin/kaflag -config config.yaml -check-config
./bin/kaflag -config config.yaml
```

On Windows, use PowerShell.

```powershell
go build -trimpath -o bin/kaflag.exe ./cmd/kaflag
.\bin\kaflag.exe -config config.yaml -check-config
.\bin\kaflag.exe -config config.yaml
```

The configuration check prints `Configuration is valid` if the settings pass
validation. Kaflag opens certificate files and contacts Kafka at startup.
Use [the endpoint checks](#verify-the-connection) to confirm the connection.

Press Ctrl+C to stop Kaflag. If you started only the local broker, run
`docker compose down` to remove it.

## Run a container

Build a local image from this checkout.

```sh
docker build -t kaflag:dev .
```

Create `config.yaml` as above. Set `host` under `server` to `0.0.0.0` inside the container.
Set the broker address to a name that resolves from the container.
`localhost` inside the container refers to that container.

The following commands work in a POSIX shell or PowerShell. They publish
the metrics port on host loopback. The mounted file must be readable by
the nonroot user in the image.

```sh
docker run --rm -v "${PWD}/config.yaml:/config.yaml:ro" kaflag:dev -config /config.yaml -check-config
docker run --rm -p 127.0.0.1:8000:8000 -v "${PWD}/config.yaml:/config.yaml:ro" kaflag:dev -config /config.yaml
```

Pass required environment variables to Docker with `-e NAME` before the image
name. Mount any certificate files read-only at the paths in your YAML file.
For the local Compose broker, run `docker compose up -d --build --wait kafka kaflag`.
That command uses [the bundled configuration](../deploy/local/kaflag.yaml).
It selects only groups and topics whose names start with `kaflag-`.

## Verify the connection

First check that the process answers on `/healthz`. Then open `/readyz`.
The process can answer HTTP requests while it’s still waiting for Kafka.
Once it’s ready, look for a familiar group on `/metrics`. A successful poll
can still omit groups that your account cannot see.

| URL | Expected result |
| --- | --- |
| [Health](http://127.0.0.1:8000/healthz) | HTTP 200 and `{"status":"ok"}` |
| [Readiness](http://127.0.0.1:8000/readyz) | HTTP 200 and `{"status":"ready"}` after all clusters have a fresh successful poll |
| [Metrics](http://127.0.0.1:8000/metrics) | `kaflag_cluster_up{cluster_name="local"} 1` for the local example |

For a new Prometheus configuration on the same host, use the example
below. If you already have a `scrape_configs` list, append only the job.
From a separate container, replace the loopback address with an address
Prometheus can reach.

```yaml
scrape_configs:
  - job_name: kaflag
    static_configs:
      - targets: ["127.0.0.1:8000"]
```

Reload Prometheus and check `up{job="kaflag"}`. A value of 1 means the
scrape succeeded. Check `kaflag_cluster_up` separately for Kafka poll status.

## Prepare a Kubernetes deployment

1. Set the broker addresses, filters and authentication in
   [config.yaml](../deploy/kubernetes/config.yaml). Use environment variables
   for secrets. The deployment reads them from the optional
   `kaflag-credentials` Secret. It mounts the optional `kaflag-kafka-tls`
   Secret at `/etc/kafka-tls`.
2. Replace the `dev` image setting in
   [kustomization.yaml](../deploy/kubernetes/kustomization.yaml) with your
   registry image and digest. Select a namespace. Check the resource limits
   against your workload.
3. Run `kubectl kustomize deploy/kubernetes`. Review the rendered image,
   ConfigMap, Secret references, probes and Service before deployment.
   This command only renders the manifests.
4. After deployment, check the pod logs and the three HTTP endpoints.
   See [deployment checks](operations.md#deployment-checks).

## Troubleshooting

| Symptom | Action |
| --- | --- |
| Port already in use | Stop the other setup. For a host process, use `-port 8002` and change the scrape target. |
| Configuration check fails | Check the field name, YAML indentation and required environment variables. Use one YAML document. |
| Readiness returns 503 | Read the logs for the affected cluster. Check DNS, advertised broker addresses, permissions and TLS settings. |
| Preview 1 reports that the broker is too old for `ConsumerGroupDescribe` | If all groups are classic, set `collector.enable_kip848: false` and restart. Preview 2 and later builds [select the API automatically](production-plan.md#which-group-api-does-kaflag-use). |
| Metrics have no group lag | Check for active assignments or stored commits. Check topic and group filters. |
| Time lag is `NaN` | For a backlog, wait for two distinct end offsets. Check that the group has committed an offset. |
| Grafana has no data | Check the Prometheus targets and workload logs. Run `docker compose --profile demo logs --tail 50 load kaflag prometheus`. |

See [metric definitions](metrics.md) for missing values and
[configuration](configuration.md) for the OTLP export limit.
