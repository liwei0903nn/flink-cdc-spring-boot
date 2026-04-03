package com.leon.flinkcdc.autoconfigure;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for Flink CDC Spring Boot Starter.
 */
@Data
@ConfigurationProperties(prefix = "flink.cdc")
public class FlinkCdcProperties {

    /**
     * Enable or disable Flink CDC auto-configuration.
     */
    private boolean enabled = true;

    /**
     * Type of the CDC source database.
     */
    private SourceType sourceType = SourceType.MYSQL;

    /**
     * MySQL source configuration.
     */
    private MysqlConfig mysql = new MysqlConfig();

    /**
     * PostgreSQL source configuration.
     */
    private PostgresConfig postgres = new PostgresConfig();

    /**
     * Flink job parallelism.
     */
    private int parallelism = 1;

    /**
     * Flink checkpoint interval in milliseconds. Set to 0 to disable.
     */
    private long checkpointInterval = 10000;

    // ==================== Enums ====================

    public enum SourceType {
        MYSQL,
        POSTGRES
    }

    // ==================== Nested configs ====================

    @Data
    public static class MysqlConfig {
        private String hostname = "localhost";
        private int port = 3306;
        private String username;
        private String password;
        private String databaseList;
        private String tableList;
        private int serverId = 6400;
    }

    @Data
    public static class PostgresConfig {
        private String hostname = "localhost";
        private int port = 5432;
        private String username;
        private String password;
        private String databaseList;
        private String schemaList = "public";
        private String tableList;
        private String slotName = "flink_cdc";
        private String decodingPluginName = "pgoutput";
    }
}
