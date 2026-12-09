package com.example.spring_reactive_xml_json_sql_server;

/**
 * Result of server-side SQL Server XQuery {@code xml_payload.value(...)} inspection.
 */
public record XmlInfo(Integer id, String rootElement, Integer elementCount) {
}
