# SOC-STREAM NiFi ingestion

The NiFi flow complements the Python producer. It reads the prepared JSONL
files without modifying them, adds `source_file` from the FlowFile filename
and an `ingestion_timestamp`, then publishes one JSON record per Kafka message
to `nifi-network-events`. The Python producer continues to publish to
`network-events`.

The Compose stack pins NiFi to 2.13.0 and creates both Kafka topics before NiFi
starts. NiFi's `ListFile` state and flow are kept in the named Compose volumes.
Files are listed once per persisted NiFi state; `FetchFile` uses the `None`
completion strategy, and the sample directory is mounted read-only.

## Start and provision

From the repository root in PowerShell:

```powershell
docker compose up -d --build kafka nifi
docker compose ps
& .\.venv\Scripts\python.exe ingestion\nifi\provision_flow.py
```

`provision_flow.py` reads `NIFI_USERNAME` and `NIFI_PASSWORD` from the process
environment or `.env`. Existing components and exact matching connections are reused, and incompatible
components cause an explicit error instead of being silently replaced. The
provisioner is not a flow reconciler: it does not remove duplicate or stale
connections. Review the live flow before rerunning it.

The NiFi 2.13.0 Kafka service fails while inspecting its dynamic Kafka
properties unless `DefaultJwtRetriever` is visible to NiFi's parent class
loader. The class is inside the Kafka client JAR bundled in the Kafka service
NAR, but the service's isolated class loader does not expose it on this API
path. `Dockerfile` builds the same NiFi version and exposes that bundled JAR in
NiFi's shared `lib` directory. The provisioning code also uses the service's
actual property names (`bootstrap.servers` and `security.protocol`) and
explicitly tracks file timestamps so scheduled listings do not repeatedly
publish unchanged files. The source files remain read-only and are not deleted.

## Validation

The NiFi Kafka service and processors are provisioned through the NiFi API.
`ListFile` tracks timestamps; its state is kept in the named NiFi state
repository volume. Provisioning can reconcile configured processor properties
without deleting existing components or input files.

Live validation on 2026-12-02 confirmed five running processors, six
connections, and JSON messages with `event_id`, `source_file`, and
`ingestion_timestamp` on `nifi-network-events`. The topic end offset reached
26,728 during the repair and 26,732 after the final validation. The final
end-to-end check added two synthetic records: one was made from a fixture with
an artificial pre-existing `ingestion_timestamp`, so that retained test record
has duplicate timestamp keys; the second verified the expected single
`source_file` and `ingestion_timestamp` fields. An earlier run before timestamp
tracking was made explicit republished the sample files; those Kafka records
were retained, so the offset is not a count of unique source events. After the
fix, repeated provisioning left the offset unchanged. Three same-named Kafka
connection-service entries were created during troubleshooting; the
provisioning code now discovers and reuses an existing service instead of
adding more. One is referenced by `PublishKafka`; the two unreferenced entries
(one disabled, one enabled) were retained rather than deleted. No NiFi
components or Kafka records were deleted.

A later read-only audit found ten connections, including duplicate
`ListFile`-to-`FetchFile` connections and extra success routes to the error
logger. On 2026-12-03, after an API flow export and explicit approval, two
duplicate `ListFile`-to-`FetchFile` connections and the two erroneous success
routes were removed. `PublishKafka` now auto-terminates its unconnected
`success` relationship, matching the provisioning definition. Verification
confirmed five running processors, six expected connections, three unchanged
controller services, and empty queues. No processors or services were deleted;
no Kafka messages, datasets, or checkpoints were deleted. The flow export is
kept outside the repository. Provisioning still does not remove stale
connections automatically.

### Validate the Medallion layers

From the repository root, validate the Spark outputs under `storage\nifi`.
These checks are read-only for the layer data and Spark checkpoints; each
command writes a CSV report under `data_quality\reports`:

```powershell
& .\.venv\Scripts\python.exe -m data_quality.validate_bronze
& .\.venv\Scripts\python.exe -m data_quality.validate_silver
& .\.venv\Scripts\python.exe -m data_quality.validate_gold
& .\.venv\Scripts\python.exe -m data_quality.validate_quarantine
```

Bronze JSONL is checked for its required schema, Kafka metadata, retained raw
payload, known rejection reasons, and key consistency. Repeated `event_id`
values are allowed in Bronze audit data. Silver, Gold, and Quarantine Parquet
are checked for their layer-specific schemas and integrity rules; Gold also
requires unique `(window_start, window_end, Label)` keys and
`attack_count + benign_count == event_count`. An empty Quarantine output is
valid when its directory exists; missing Bronze, Silver, or Gold data fails
validation.

Reports:

- `data_quality\reports\bronze_validation_report.csv`
- `data_quality\reports\silver_validation_report.csv`
- `data_quality\reports\gold_validation_report.csv`
- `data_quality\reports\quarantine_validation_report.csv`

Each command exits with a non-zero status when its validation fails. A failed
Silver report is a quality finding, not a request to rewrite existing Parquet;
inspect the report before deciding whether upstream processing needs a change.

#### Backfill legacy Silver source files

The Silver output may contain older rows whose Kafka payload did not include
`source_file`. The backfill uses each `event_id` in `data\samples\*.jsonl` to
recover its exact prepared filename. It refuses to run if an ID is missing or
maps to conflicting files.

Stop any Spark application first, then preview and apply from the repository
root:

```powershell
& .\.venv\Scripts\python.exe -m data_quality.backfill_silver_source_file
& .\.venv\Scripts\python.exe -m data_quality.backfill_silver_source_file --apply
```

`--apply` creates a full sibling backup of `storage\nifi\silver`, rewrites the
same Parquet filenames with only `source_file` filled, validates the staged
output, then promotes it to the original path. It preserves the Spark
`_spark_metadata` log and does not reset or modify any checkpoint. Keep the
backup until the pipeline has been restarted and verified.

Check Kafka's topic offset and inspect a few records:

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh `
  --bootstrap-server localhost:19092 `
  --topic nifi-network-events `
  --time -1

docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:19092 `
  --topic nifi-network-events `
  --from-beginning `
  --max-messages 3 `
  --property print.key=true
```

The Python producer remains on `network-events`; NiFi publishes to the
separate `nifi-network-events` topic. Spark defaults to `KAFKA_TOPIC` (normally
`network-events`); use `--topic nifi-network-events` for the NiFi path and keep
its `checkpoints/spark_nifi` and `storage/nifi/*` paths separate. Only one Spark
application should be active. A change to the subscribed topic set requires a
planned checkpoint and output-path strategy; do not restart the active stream
or reuse its checkpoint with a different source configuration.

For the local self-signed NiFi certificate, the script permits TLS without
certificate verification only when `NIFI_BASE_URL` points to localhost. For a
remote NiFi host, set `NIFI_CA_CERT` to a trusted CA certificate. Do not expose
the default local credentials or this local TLS setup to an untrusted network.

Check the NiFi flow and logs:

```powershell
docker compose logs --tail 80 nifi
```
