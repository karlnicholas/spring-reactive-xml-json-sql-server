package com.example.spring_reactive_xml_json_sql_server;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Reactive REST demo of SQL Server {@code XML} and native SQL Server 2025 {@code JSON}
 * columns using {@code org.mssqllib.r2dbc.mssql}.
 *
 * <p>Flyway migrates {@code dbo.documents} through JDBC during startup. After that,
 * {@link DocumentController} serves HTTP on WebFlux and streams XML and JSON payloads
 * to and from SQL Server through R2DBC without buffering full documents when streaming.
 */
@SpringBootApplication
public class SpringReactiveXmlJsonSqlServerApplication {

	public static void main(String[] args) {
		SpringApplication.run(SpringReactiveXmlJsonSqlServerApplication.class, args);
	}

}
