package com.example.spring_reactive_xml_json_sql_server;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.DynamicPropertyRegistrar;
import org.testcontainers.containers.MSSQLServerContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Starts a local SQL Server 2025 Docker container via Testcontainers and wires both
 * {@code spring.r2dbc.*} (with {@code encrypt=true&trustServerCertificate=true}) and
 * {@code spring.flyway.*} to it. Used by both {@link TestSpringReactiveXmlJsonSqlServerApplication}
 * ({@code mvnw spring-boot:test-run}) and {@link SpringReactiveXmlJsonSqlServerIT}.
 */
@TestConfiguration(proxyBeanMethods = false)
class TestcontainersConfiguration {

	@Bean(initMethod = "start", destroyMethod = "stop")
	MSSQLServerContainer<?> sqlServerContainer() {
		return new MSSQLServerContainer<>(
				DockerImageName.parse("mcr.microsoft.com/mssql/server:2025-latest"))
				.acceptLicense();
	}

	@Bean
	DynamicPropertyRegistrar sqlServerProperties(MSSQLServerContainer<?> sqlServer) {
		return registry -> {
			registry.add("spring.r2dbc.url", () -> String.format(
					"r2dbc:mssql://%s:%d/master?encrypt=true&trustServerCertificate=true",
					sqlServer.getHost(),
					sqlServer.getMappedPort(MSSQLServerContainer.MS_SQL_SERVER_PORT)));
			registry.add("spring.r2dbc.username", sqlServer::getUsername);
			registry.add("spring.r2dbc.password", sqlServer::getPassword);

			registry.add("spring.flyway.url", () -> String.format(
					"jdbc:sqlserver://%s:%d;databaseName=master;encrypt=true;trustServerCertificate=true",
					sqlServer.getHost(),
					sqlServer.getMappedPort(MSSQLServerContainer.MS_SQL_SERVER_PORT)));
			registry.add("spring.flyway.user", sqlServer::getUsername);
			registry.add("spring.flyway.password", sqlServer::getPassword);
		};
	}

}
