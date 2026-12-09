package com.example.spring_reactive_xml_json_sql_server;

/**
 * One row of {@code dbo.documents}, including the R2DBC {@link io.r2dbc.spi.Type} names
 * reported by {@code org.mssqllib.r2dbc.mssql} for the XML and JSON columns.
 */
public record DocumentRecord(
		Integer id,
		String title,
		String xmlType,
		String xmlPayload,
		String jsonType,
		String jsonPayload) {
}
