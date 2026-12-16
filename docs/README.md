# RetailSync documentation guide

## Public repository scope

This repository provides application code and reference documentation. The `confluent/` directory is maintained separately and ignored by Git. GitHub clones do not include the connector configurations, Flink SQL, Avro schemas, cloud snapshots, or scripts inside that directory.

Paths such as `confluent/...` in the deployment documentation refer to files on the operator's machine after a compatible deployment bundle has been supplied. The complete deployment runbook cannot be executed from this clone alone. Untracking the directory does not stop existing cloud resources or remove Git history.

## Reading order

1. [Main README](../README.md): overview and API startup with prepared databases.
2. [Architecture](architecture.md), [data model](data-model.md), and [API contracts](api-contracts.md): functionality and system boundaries.
3. [CDC contracts](cdc-contracts.md) and [data lineage](data-lineage.md): event contracts and reference data flow.
4. [Neon setup](neon-setup.md), [Confluent Cloud setup](confluent-cloud-setup.md), and [SPEC-006](../specs/006-neon-confluent-cloud-runbook.md): deployment references for operators with the separate bundle.
5. [Demo runbook](demo-runbook.md) and [presentation script](presentation-script.md): demonstrations on a prepared environment.
6. [Observability](observability.md) and [specs](../specs/README.md): monitoring, validation, and historical results.

## Prerequisites by task

| Task | Requirements |
|---|---|
| Run the API and UI | Python, a source database, and the RetailSync schema |
| Compare source, replica, and Flink data | A target database, running connectors, and active Flink statements |
| Deploy the pipeline from scratch | The separate `confluent/` bundle, service accounts, and configuration |
| Run the local Confluent stack | Docker and the configuration files/JARs required by the runbook |
| Generate or validate lineage | Connector configurations and Flink SQL from the separate bundle |
| Run integration or live tests | The corresponding services, environment variables, and demo data |

Resource IDs, connector counts, and PASS results in the documentation describe the reference deployment; they do not establish the current cloud state. Check the actual service status before a demonstration. Seed, warm-up, and end-to-end scripts may modify data, so use dedicated demo databases.
