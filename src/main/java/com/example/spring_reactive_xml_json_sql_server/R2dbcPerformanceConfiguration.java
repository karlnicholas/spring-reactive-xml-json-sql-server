package com.example.spring_reactive_xml_json_sql_server;

import org.mssqllib.r2dbc.mssql.TdsLibOptions;
import org.springframework.boot.r2dbc.autoconfigure.ConnectionFactoryOptionsBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Registers {@link R2dbcPerformanceMonitor} with the mssqllib R2DBC driver via
 * {@link TdsLibOptions#PERFORMANCE_LOG_CALLBACK}.
 */
@Configuration
public class R2dbcPerformanceConfiguration {

	@Bean
	ConnectionFactoryOptionsBuilderCustomizer performanceLogCallbackCustomizer(
			R2dbcPerformanceMonitor performanceMonitor) {
		return builder -> builder.option(TdsLibOptions.PERFORMANCE_LOG_CALLBACK, performanceMonitor);
	}

}
