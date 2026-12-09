# spring-reactive-xml-json-sql-server

A Spring Boot demonstration of a reactive REST API for SQL Server **`XML`** and native SQL Server 2025 **`JSON`** columns using the [mssqllib](http://www.mssqllib.org) R2DBC driver (`1.0.8-SNAPSHOT`).

[mssqllib](http://www.mssqllib.org) is a public-domain R2DBC driver for SQL Server. It speaks TDS over JDK NIO sockets and Reactor. Installation, releases, authentication, and the Spring Boot guide are on that site.

## What the demo does

The HTTP stack is WebFlux (`spring-boot-starter-webflux`). Queries go through `DatabaseClient` from `spring-boot-starter-r2dbc` and the mssqllib driver with its default streaming LOB mode (`materializeLobs=false`).

`src/main/resources/db/migration/V1__create_documents.sql` creates `dbo.documents`:

- `id INT IDENTITY(1, 1) PRIMARY KEY`
- `title VARCHAR(200) NOT NULL`
- `xml_payload XML NULL` — native SQL Server `XML` (`MssqlType.XML`, TDS `0xF1`)
- `json_payload JSON NULL` — native SQL Server 2025 `JSON` (`MssqlType.JSON`, TDS `0xF4` UTF-8 PLP) on SQL Server 2025 / Azure SQL Database; automatically falls back to `NVARCHAR(MAX)` on SQL Server 2022 and earlier.

The REST API listens on port `8080` and demonstrates:

- Explicit typed binding with `Parameters.in(MssqlType.XML, ...)` and `Parameters.in(MssqlType.JSON, ...)` (including typed `NULL`s and reactive `Clob` uploads).
- Column metadata inspection (`MssqlType.XML` `"xml"` and `MssqlType.JSON` `"json"`).
- End-to-end streaming XML and JSON download/upload (`GET`/`PUT /documents/{id}/xml` and `/json`) straight from and to TDS PLP chunks without buffering full documents.
- Column-order streaming LOB draining (`xml_payload` then `json_payload`) inside `DatabaseClient.inConnection(...)`.
- Server-side SQL Server XQuery (`xml_payload.value(...)`) and `JSON_VALUE(json_payload, @path)`.
- Native SQL Server validation of malformed XML and JSON mapped to HTTP `400 Bad Request`.

## Prerequisites

- Java 17
- `org.mssqllib.r2dbc.mssql:r2dbc-mssql:1.0.8-SNAPSHOT` installed in your local Maven repository (until `1.0.8` is published)
- Docker Desktop (for `mvnw spring-boot:test-run` and `mvnw verify -Pit`, which start `mcr.microsoft.com/mssql/server:2025-latest` via Testcontainers) or a local SQL Server 2025 (or 2022) instance on `localhost:1433` for `mvnw spring-boot:run`

## Run with Docker (zero setup — recommended)

With Docker Desktop running, start the application backed by an automatic SQL Server 2025 Testcontainer:

```text
mvnw spring-boot:test-run
```

On Windows:

```text
mvnw.cmd spring-boot:test-run
```

Or run `TestSpringReactiveXmlJsonSqlServerApplication` directly from IntelliJ. This starts `mcr.microsoft.com/mssql/server:2025-latest` in Docker, runs the Flyway migration (`dbo.documents` with native `XML` and `JSON` columns), and leaves the REST API running on `http://localhost:8080`. Stopping the process (`Ctrl+C` or Stop in IntelliJ) automatically stops and removes the Docker container.

## Build & integration tests

`mvnw package` (and `mvnw test`) compiles and packages the application **without** starting Docker or requiring a running SQL Server:

```text
mvnw package
```

To run the SQL Server 2025 Testcontainers integration suite (`SpringReactiveXmlJsonSqlServerIT`) with Docker Desktop running:

```text
mvnw verify -Pit
```

On Windows:

```text
mvnw.cmd verify -Pit
```

`SpringReactiveXmlJsonSqlServerIT` reuses `TestcontainersConfiguration` (`mcr.microsoft.com/mssql/server:2025-latest`), runs Flyway, and verifies CRUD, multi-chunk (>64 KB) UTF-8 streaming XML/JSON uploads and downloads, typed NULLs, server-side XML XQuery and `JSON_VALUE`, invalid XML/JSON `400` responses, diagnostics, and Actuator health.

## Run against a standalone SQL Server

If you prefer an existing SQL Server instance on `localhost:1433`, the local `application.properties` demo login is:

| | |
| --- | --- |
| Database | `demoxmljson` |
| Login | `demoxmljsonuser` |
| Password | `demoxmljsonpassword` |

Run `sql/create-database.sql` once against your local SQL Server on `localhost:1433`:

```text
sqlcmd -S localhost,1433 -U sa -P "<YourStrongPassword>" -C -b -i sql/create-database.sql
```

Then start the application:

```text
mvnw.cmd spring-boot:run
```

Try the endpoints. On Windows PowerShell, use `curl.exe` so PowerShell does not treat `curl` as `Invoke-WebRequest`:

```text
# Create a document with both XML and JSON payloads
curl -i -X POST http://localhost:8080/documents ^
  -H "Content-Type: application/json" ^
  -d "{\"title\":\"Catalog\",\"xmlPayload\":\"<catalog><book id=\\\"1\\\"><title>TDS</title></book></catalog>\",\"jsonPayload\":\"{\\\"author\\\":\\\"Karl\\\",\\\"year\\\":2026}\"}"

# List summaries (without pulling full LOBs)
curl http://localhost:8080/documents

# Read full document + R2DBC column types (xml / json)
curl http://localhost:8080/documents/1

# Stream raw XML and raw JSON directly from SQL Server
curl http://localhost:8080/documents/1/xml
curl http://localhost:8080/documents/1/json

# Stream raw XML and raw JSON uploads directly into SQL Server
curl -i -X PUT http://localhost:8080/documents/1/xml -H "Content-Type: application/xml" -d "<catalog><book id=\"2\"><title>Streamed</title></book></catalog>"
curl -i -X PUT http://localhost:8080/documents/1/json -H "Content-Type: application/json" -d "{\"author\":\"Karl\",\"streamed\":true}"

# Server-side SQL Server XQuery and JSON_VALUE
curl http://localhost:8080/documents/1/xml/info
curl "http://localhost:8080/documents/1/json/value?path=$.author"

# Delete
curl -i -X DELETE http://localhost:8080/documents/1

# Diagnostics & health
curl http://localhost:8080/diagnostics/db
curl http://localhost:8080/diagnostics/pool
curl http://localhost:8080/actuator/health
```

## How the driver works here

- **Streaming LOBs (`materializeLobs=false`)**: Both `XML` and SQL Server 2025 `JSON` arrive over TDS PLP as live `Clob` streams. `DocumentRepository` runs streaming reads inside `DatabaseClient.inConnection(...)` and `DatabaseClient.inConnectionMany(...)` so the R2DBC connection stays checked out until `Clob.stream()` completes or is cancelled.
- **Column-order draining**: When `SELECT id, title, xml_payload, json_payload` returns two streaming LOB columns in one row, `xml_payload` is drained completely before `row.get("json_payload", Clob.class)` is called.
- **Explicit types**: Binding with `Parameters.in(MssqlType.XML, ...)` sends native TDS `0xF1` (UTF-16LE PLP). Binding with `Parameters.in(MssqlType.JSON, ...)` sends native TDS `0xF4` (UTF-8 PLP) whenever SQL Server 2025 negotiates `JSONSUPPORT` (`0x0D`) during `LOGIN7`, and automatically falls back to `NVARCHAR(MAX)` on SQL Server 2022 and earlier.
- **Identity readback**: `Statement.returnGeneratedValues` throws on `r2dbc-mssql`, so `INSERT` uses `OUTPUT INSERTED.id`.
- **Classpath**: Keep `io.r2dbc:r2dbc-mssql` off the classpath so only `org.mssqllib.r2dbc.mssql` registers the `mssql` R2DBC driver. `reactor-core` is excluded from `r2dbc-mssql` so Spring Boot's Reactor BOM wins.

More Spring Boot wiring is in the [mssqllib Spring Boot guide](http://www.mssqllib.org/spring.html).
