package com.example.spring_reactive_xml_json_sql_server;

import java.util.Optional;

import io.r2dbc.spi.Clob;
import io.r2dbc.spi.Parameters;
import io.r2dbc.spi.Result;
import org.mssqllib.r2dbc.mssql.MssqlType;
import org.reactivestreams.Publisher;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Reactive access to {@code dbo.documents} through Spring's {@link DatabaseClient}
 * and {@code org.mssqllib.r2dbc.mssql}.
 *
 * <p>With the driver's default {@code materializeLobs=false}, SQL Server {@code XML} and
 * {@code JSON} columns stream over TDS PLP as reactive {@link Clob} values:
 * <ul>
 *   <li>Outbound parameters use {@link Parameters#in(io.r2dbc.spi.Type, Object)} with
 *       {@link MssqlType#XML} and {@link MssqlType#JSON}. On SQL Server 2025,
 *       {@link MssqlType#JSON} sends native TDS {@code 0xF4} UTF-8 PLP; on SQL Server 2022,
 *       the driver automatically falls back to {@code NVARCHAR(MAX)}.</li>
 *   <li>Streaming reads and multi-LOB row reads run inside
 *       {@link DatabaseClient#inConnection} / {@link DatabaseClient#inConnectionMany} so the
 *       R2DBC connection remains checked out until every {@link Clob#stream()} finishes.</li>
 *   <li>When one row contains multiple streaming columns ({@code xml_payload} then
 *       {@code json_payload}), each {@link Clob} is drained in column order before reading
 *       the next column.</li>
 * </ul>
 */
@Repository
public class DocumentRepository {

	private final DatabaseClient databaseClient;

	public DocumentRepository(DatabaseClient databaseClient) {
		this.databaseClient = databaseClient;
	}

	public Flux<DocumentSummary> findAll() {
		return databaseClient.sql("""
				SELECT id,
				       title,
				       CASE WHEN xml_payload IS NOT NULL THEN 1 ELSE 0 END AS has_xml,
				       CASE WHEN json_payload IS NOT NULL THEN 1 ELSE 0 END AS has_json
				FROM dbo.documents
				ORDER BY id
				""")
			.map(row -> new DocumentSummary(
				row.get("id", Integer.class),
				row.get("title", String.class),
				Integer.valueOf(1).equals(row.get("has_xml", Integer.class)),
				Integer.valueOf(1).equals(row.get("has_json", Integer.class))))
			.all();
	}

	public Mono<DocumentRecord> findById(int id) {
		return databaseClient.inConnection(connection ->
			Flux.from(connection.createStatement("""
					SELECT id, title, xml_payload, json_payload
					FROM dbo.documents
					WHERE id = @id
					""")
				.bind("@id", id)
				.execute())
			.concatMap(result -> result.map((row, meta) -> {
				Integer rowId = row.get("id", Integer.class);
				String title = row.get("title", String.class);
				String xmlType = meta.getColumnMetadata("xml_payload").getType().getName();
				String jsonType = meta.getColumnMetadata("json_payload").getType().getName();

				// Drain streaming LOBs in column order: xml_payload before json_payload.
				Clob xmlClob = row.get("xml_payload", Clob.class);
				return readClobOrEmpty(xmlClob).flatMap(xml -> {
					Clob jsonClob = row.get("json_payload", Clob.class);
					return readClobOrEmpty(jsonClob)
						.map(json -> new DocumentRecord(
							rowId, title, xmlType, xml.orElse(null), jsonType, json.orElse(null)));
				});
			}))
			.concatMap(mono -> mono)
			.singleOrEmpty());
	}

	/**
	 * Inserts one row with explicit {@link MssqlType#XML} and {@link MssqlType#JSON}
	 * parameter bindings (including typed NULLs) and reads the assigned identity via
	 * {@code OUTPUT INSERTED.id}.
	 */
	public Mono<DocumentRecord> insert(String title, String xmlPayload, String jsonPayload) {
		return databaseClient.inConnection(connection ->
			Flux.from(connection.createStatement("""
					INSERT INTO dbo.documents (title, xml_payload, json_payload)
					OUTPUT INSERTED.id
					VALUES (@title, @xml, @json)
					""")
				.bind("@title", title)
				.bind("@xml", xmlPayload == null
					? Parameters.in(MssqlType.XML)
					: Parameters.in(MssqlType.XML, xmlPayload))
				.bind("@json", jsonPayload == null
					? Parameters.in(MssqlType.JSON)
					: Parameters.in(MssqlType.JSON, jsonPayload))
				.execute())
			.concatMap(result -> result.map((row, meta) -> row.get("id", Integer.class)))
			.single())
			.flatMap(this::findById);
	}

	/**
	 * Streams the {@code XML} column straight from TDS PLP chunks without buffering the whole
	 * document in memory. Empty when the row does not exist or {@code xml_payload} is NULL.
	 */
	public Flux<String> streamXml(int id) {
		return streamColumn(id, "xml_payload");
	}

	/**
	 * Streams the {@code JSON} column straight from TDS PLP chunks without buffering the whole
	 * document in memory. Empty when the row does not exist or {@code json_payload} is NULL.
	 */
	public Flux<String> streamJson(int id) {
		return streamColumn(id, "json_payload");
	}

	/**
	 * Streams an incoming reactive character sequence directly into the {@code XML} column
	 * using {@link Parameters#in(io.r2dbc.spi.Type, Object)} with {@link MssqlType#XML} and
	 * {@link Clob#from(Publisher)}.
	 */
	public Mono<Boolean> updateXmlStream(int id, Publisher<? extends CharSequence> xmlChunks) {
		return updateStreamColumn(id, "xml_payload", MssqlType.XML, xmlChunks);
	}

	/**
	 * Streams an incoming reactive character sequence directly into the {@code JSON} column
	 * using {@link Parameters#in(io.r2dbc.spi.Type, Object)} with {@link MssqlType#JSON} and
	 * {@link Clob#from(Publisher)}.
	 */
	public Mono<Boolean> updateJsonStream(int id, Publisher<? extends CharSequence> jsonChunks) {
		return updateStreamColumn(id, "json_payload", MssqlType.JSON, jsonChunks);
	}

	/**
	 * Runs SQL Server XQuery {@code .value(...)} against the native {@code XML} column.
	 */
	public Mono<XmlInfo> queryXmlInfo(int id) {
		return databaseClient.sql("""
				SELECT id,
				       xml_payload.value('local-name(/*[1])', 'NVARCHAR(200)') AS root_element,
				       xml_payload.value('count(//*)', 'INT') AS element_count
				FROM dbo.documents
				WHERE id = :id AND xml_payload IS NOT NULL
				""")
			.bind("id", id)
			.map(row -> new XmlInfo(
				row.get("id", Integer.class),
				row.get("root_element", String.class),
				row.get("element_count", Integer.class)))
			.one();
	}

	/**
	 * Runs parameterized {@code JSON_VALUE(json_payload, :path)} against the {@code JSON} column.
	 */
	public Mono<JsonValueResult> queryJsonValue(int id, String path) {
		return databaseClient.sql("""
				SELECT id, JSON_VALUE(json_payload, :path) AS extracted
				FROM dbo.documents
				WHERE id = :id AND json_payload IS NOT NULL
				""")
			.bind("id", id)
			.bind("path", path)
			.map(row -> new JsonValueResult(
				row.get("id", Integer.class),
				path,
				row.get("extracted", String.class)))
			.one();
	}

	public Mono<Boolean> deleteById(int id) {
		return databaseClient.sql("DELETE FROM dbo.documents WHERE id = :id")
			.bind("id", id)
			.fetch()
			.rowsUpdated()
			.map(updated -> updated > 0);
	}

	private Flux<String> streamColumn(int id, String columnName) {
		String sql = "SELECT " + columnName + " FROM dbo.documents WHERE id = @id";
		return databaseClient.inConnectionMany(connection ->
			Flux.from(connection.createStatement(sql)
				.bind("@id", id)
				.execute())
			.concatMap(result -> result.map((row, meta) -> {
				Clob clob = row.get(columnName, Clob.class);
				return clob == null
					? Flux.<String>empty()
					: Flux.from(clob.stream()).map(CharSequence::toString);
			}))
			.concatMap(chunks -> chunks));
	}

	private Mono<Boolean> updateStreamColumn(
			int id, String columnName, MssqlType type, Publisher<? extends CharSequence> chunks) {
		String sql = "UPDATE dbo.documents SET " + columnName + " = @payload WHERE id = @id";
		return databaseClient.inConnection(connection ->
			Flux.from(connection.createStatement(sql)
				.bind("@id", id)
				.bind("@payload", Parameters.in(type, Clob.from(chunks)))
				.execute())
			.flatMap(Result::getRowsUpdated)
			.reduce(0L, Long::sum)
			.map(updated -> updated > 0));
	}

	private static Mono<Optional<String>> readClobOrEmpty(Clob clob) {
		if (clob == null) {
			return Mono.just(Optional.empty());
		}
		return Flux.from(clob.stream())
			.collect(StringBuilder::new, StringBuilder::append)
			.map(sb -> Optional.of(sb.toString()));
	}

}
