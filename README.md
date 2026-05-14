# SQL Server CDC, Debezium, Kafka, and a .NET SCD Consumer

This repository is a runnable local demo of change data capture from SQL Server into Kafka, then into a slowly changing dimension built by a C# consumer.

The stack shows this flow:

```text
SQL Server 2025 source table
  -> SQL Server CDC tables
  -> Debezium SQL Server connector
  -> Kafka topic
  -> .NET 10 consumer
  -> SQL Server warehouse dimension table
```

## What It Demonstrates

The source system is `cdc_demo.Sales.Customers`. SQL Server CDC is enabled for that table, so inserts, updates, and deletes are captured by SQL Server.

Debezium reads those SQL Server CDC changes and publishes JSON events to Kafka topic:

```text
cdc-demo.cdc_demo.Sales.Customers
```

The .NET 10 consumer reads the Debezium events and materializes a slowly changing dimension Type 2 table in the same SQL Server instance:

```text
warehouse.dim.DimCustomer
```

SCD Type 2 behavior in this demo:

- Snapshot and insert events create current dimension rows.
- Update events expire the previous version with `ValidTo` and `IsCurrent = 0`, then insert a new current version.
- Delete events expire the current version without inserting a replacement.

## Services

- `sqlserver`: SQL Server 2025 with SQL Agent enabled for CDC capture.
- `sqlserver-init`: creates the source database/table, seeds sample data, and enables CDC.
- `kafka`: local Kafka broker.
- `connect`: Debezium Kafka Connect worker.
- `register-connector`: registers the SQL Server Debezium connector.
- `scd-consumer`: .NET 10 C# consumer that builds `warehouse.dim.DimCustomer`.
- `cdc-workload`: continuously performs inserts, updates, and deletes against the source table.
- `kafka-ui`: browser UI for Kafka topics and the Debezium connector.

## Requirements

- Docker Compose
- Enough memory for SQL Server, Kafka, Kafka Connect, and the .NET consumer

On Apple Silicon Macs, the SQL Server container runs as `linux/amd64` under emulation. This compose file pins SQL Server to a current SQL Server 2025 CU image because older 2025 tags can crash during startup under Docker Desktop emulation.

The SQL Server password defaults to:

```text
Change_this_password_123!
```

Override it with `SQLSERVER_PASSWORD` if you want:

```bash
SQLSERVER_PASSWORD='Your_Strong_Password_123!' docker compose up --build
```

## Run The Demo

Start everything:

```bash
docker compose up --build
```

Open Kafka UI:

```text
http://localhost:8080
```

Useful things to inspect in Kafka UI:

- Cluster: `local`
- Kafka Connect worker: `debezium`
- Connector: `sqlserver-customers`
- Topic: `cdc-demo.cdc_demo.Sales.Customers`

Watch the workload and consumer:

```bash
docker compose logs -f cdc-workload scd-consumer
```

## Continuous Source Changes

The `cdc-workload` service starts after the Debezium connector is registered. Every five seconds it:

- Updates one random customer.
- Inserts one generated customer.
- Deletes one generated customer after the generated set grows past eight rows.

This keeps CDC active without needing to manually run SQL.

## Manual Changes

You can also run a deterministic mutation script:

```bash
docker compose run --rm -T sqlserver-init /bin/bash -lc \
  'SQLCMD=/opt/mssql-tools18/bin/sqlcmd;
   if [ ! -x "$SQLCMD" ]; then SQLCMD=/opt/mssql-tools/bin/sqlcmd; fi;
   "$SQLCMD" -S sqlserver -U sa -P "$SQLSERVER_PASSWORD" -C -i /sql/02-mutate-customers.sql'
```

That script updates Grace Hopper, inserts Dorothy Vaughan, and deletes Katherine Johnson.

## Inspect SQL Server

The source table lives in `cdc_demo`:

```bash
docker compose run --rm -T sqlserver-init /bin/bash -lc \
  'SQLCMD=/opt/mssql-tools18/bin/sqlcmd;
   if [ ! -x "$SQLCMD" ]; then SQLCMD=/opt/mssql-tools/bin/sqlcmd; fi;
   "$SQLCMD" -S sqlserver -U sa -P "$SQLSERVER_PASSWORD" -C -d cdc_demo \
     -Q "SELECT TOP (20) CustomerId, CustomerCode, FullName, City, LoyaltyTier, UpdatedAt FROM Sales.Customers ORDER BY CustomerId DESC;"'
```

The SCD Type 2 dimension lives in `warehouse`:

```bash
docker compose run --rm -T sqlserver-init /bin/bash -lc \
  'SQLCMD=/opt/mssql-tools18/bin/sqlcmd;
   if [ ! -x "$SQLCMD" ]; then SQLCMD=/opt/mssql-tools/bin/sqlcmd; fi;
   "$SQLCMD" -S sqlserver -U sa -P "$SQLSERVER_PASSWORD" -C -d warehouse \
     -Q "SELECT TOP (50) CustomerKey, CustomerId, FullName, City, LoyaltyTier, ValidFrom, ValidTo, IsCurrent, SourceOperation FROM dim.DimCustomer ORDER BY CustomerId, CustomerKey;"'
```

Current dimension rows only:

```bash
docker compose run --rm -T sqlserver-init /bin/bash -lc \
  'SQLCMD=/opt/mssql-tools18/bin/sqlcmd;
   if [ ! -x "$SQLCMD" ]; then SQLCMD=/opt/mssql-tools/bin/sqlcmd; fi;
   "$SQLCMD" -S sqlserver -U sa -P "$SQLSERVER_PASSWORD" -C -d warehouse \
     -Q "SELECT CustomerId, FullName, City, LoyaltyTier, ValidFrom FROM dim.DimCustomer WHERE IsCurrent = 1 ORDER BY CustomerId;"'
```

## Project Layout

- `docker-compose.yml`: wires SQL Server, Kafka, Debezium Connect, connector registration, Kafka UI, workload generation, and the C# consumer.
- `sql/01-init-cdc.sql`: creates the source database/table, seeds sample rows, and enables SQL Server CDC.
- `sql/02-mutate-customers.sql`: optional deterministic insert, update, and delete script.
- `sql/03-generate-workload.sql`: continuous workload used by the `cdc-workload` service.
- `debezium/sqlserver-customers-connector.json`: Debezium SQL Server connector configuration.
- `consumer/src/ScdConsumer/Program.cs`: Kafka consumer and SCD Type 2 materialization logic.
- `consumer/Dockerfile`: .NET 10 container build for the consumer.

## Reset

Stop everything and remove volumes:

```bash
docker compose down -v
```

This deletes SQL Server and Kafka data, including the source table, CDC state, Kafka topics, and the warehouse dimension.

## Troubleshooting

Check service status:

```bash
docker compose ps
```

Check connector registration:

```bash
curl -sS http://localhost:8083/connectors/sqlserver-customers/status
```

If you change connector configuration, the easiest reset is:

```bash
docker compose down -v
docker compose up --build
```

If the SQL Server container is slow to start, leave the stack running. The init service waits until SQL Server accepts connections before enabling CDC.
