# Security

## Report a vulnerability

Send a [private report](https://github.com/JoelShajan/kaflag/security/advisories/new)
if the option is available. If the link is unavailable, open a public issue
asking for a private contact. Save the details for the private conversation.

Tell us which version you ran and how to reproduce the problem with
sample data. Describe the impact. Remove secrets and internal addresses
from any configuration or log excerpts before sharing them.

## Kafka access

Kaflag reads metadata, group descriptions, committed offsets and partition
bounds. Use a dedicated account. Limit access to the topics and groups you
intend to monitor. Start with DESCRIBE access to those resources and check
the discovery permissions required by your broker or provider. Verify the
result with a known group. A successful poll alone cannot establish that
the account sees every intended resource.

The exporter does not produce records, join the monitored groups or commit
offsets. The **test utilities** create topics, write records and change
consumer offsets. Run them only on disposable brokers.

## Protect credentials and endpoints

- Use TLS with certificate verification for remote Kafka connections.
  Configure SASL and TLS separately. A static OAuth token needs replacement
  before expiry. Restart Kaflag to load new credentials.
- Supply secrets through the process environment or mounted files.
  Keep private keys outside the Docker build context. Check the value of
  `KAFKA_BROKERS` before using credentials for the first cluster.
- The HTTP listener has no built-in access control or TLS. Metrics can
  include group names, topics and client hosts. Restrict network access or
  use an authenticated proxy. Bind to `127.0.0.1` for host-only access.
- For remote OTLP receivers, set `otlp.insecure: false` to use TLS.
  The default when this field is omitted is `true`.
- Keep the demo on loopback. Its Grafana dashboard allows anonymous viewing.
  The workload control endpoints have no login. The security profile uses
  disposable test credentials.

See [configuration](docs/configuration.md) for the settings and
[release checks](docs/open-source-release.md) for the planned scans.
