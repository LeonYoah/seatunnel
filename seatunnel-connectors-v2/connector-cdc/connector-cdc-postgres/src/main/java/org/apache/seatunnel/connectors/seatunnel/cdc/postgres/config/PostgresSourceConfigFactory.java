/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.cdc.postgres.config;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfigFactory;
import org.apache.seatunnel.connectors.cdc.debezium.EmbeddedDatabaseHistory;

import io.debezium.connector.postgresql.PostgresConnector;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkNotNull;

public class PostgresSourceConfigFactory extends JdbcSourceConfigFactory {

    private static final String DATABASE_SERVER_NAME = "postgres_cdc_source";

    private static final String DRIVER_CLASS_NAME = "org.postgresql.Driver";

    private static final Set<String> SSL_MODES =
            Collections.unmodifiableSet(
                    new HashSet<>(Arrays.asList("disable", "require", "verify-ca", "verify-full")));

    private static final Set<String> PUBLICATION_AUTOCREATE_MODES =
            Collections.unmodifiableSet(
                    new HashSet<>(Arrays.asList("disabled", "filtered", "all_tables")));

    private String decodingPluginName =
            PostgresIncrementalSourceOptions.DECODING_PLUGIN_NAME.defaultValue();

    private String slotName = PostgresIncrementalSourceOptions.SLOT_NAME.defaultValue();

    private List<String> schemaList;

    private String sslmode;

    private String publicationName;

    private String publicationAutocreateMode;

    @Override
    public JdbcSourceConfigFactory fromReadonlyConfig(ReadonlyConfig config) {
        super.fromReadonlyConfig(config);
        this.decodingPluginName = config.get(PostgresIncrementalSourceOptions.DECODING_PLUGIN_NAME);
        this.slotName = config.get(PostgresIncrementalSourceOptions.SLOT_NAME);
        this.schemaList = config.get(PostgresIncrementalSourceOptions.SCHEMA_NAME);
        this.sslmode =
                config.getOptional(PostgresIncrementalSourceOptions.SSL_MODE)
                        .map(PostgresSourceConfigFactory::validateSslMode)
                        .orElse(null);
        this.publicationName =
                config.getOptional(PostgresIncrementalSourceOptions.PUBLICATION_NAME)
                        .map(String::trim)
                        .filter(StringUtils::isNotEmpty)
                        .orElse(null);
        this.publicationAutocreateMode =
                config.getOptional(PostgresIncrementalSourceOptions.PUBLICATION_AUTOCREATE_MODE)
                        .map(PostgresSourceConfigFactory::validatePublicationAutocreateMode)
                        .orElse(null);
        return this;
    }

    @Override
    public PostgresSourceConfig create(int subtask) {
        Properties props = new Properties();
        props.setProperty("connector.class", PostgresConnector.class.getCanonicalName());
        // hard code server name, because we don't need to distinguish it, docs:
        // Logical name that identifies and provides a namespace for the particular PostgreSQL
        // database server/cluster being monitored. The logical name should be unique across
        // all other connectors, since it is used as a prefix for all Kafka topic names coming
        // from this connector. Only alphanumeric characters and underscores should be used.
        props.setProperty("database.server.name", DATABASE_SERVER_NAME);
        props.setProperty("database.hostname", checkNotNull(hostname));
        props.setProperty("database.user", checkNotNull(username));
        props.setProperty("database.password", checkNotNull(password));
        props.setProperty("database.port", String.valueOf(port));
        props.setProperty("database.dbname", checkNotNull(databaseList.get(0)));
        props.setProperty("plugin.name", decodingPluginName);
        props.setProperty("slot.name", slotName);

        // database history
        props.setProperty("database.history", EmbeddedDatabaseHistory.class.getCanonicalName());
        props.setProperty("database.history.instance.name", UUID.randomUUID() + "_" + subtask);
        props.setProperty("database.history.skip.unparseable.ddl", String.valueOf(true));
        props.setProperty("database.history.refer.ddl", String.valueOf(true));

        props.setProperty("database.tcpKeepAlive", String.valueOf(true));
        props.setProperty("include.schema.changes", String.valueOf(false));

        if (schemaList != null) {
            props.setProperty("schema.include.list", String.join(",", schemaList));
        }

        if (tableList != null) {
            // pg identifier is of the form schemaName.tableName
            props.setProperty(
                    "table.include.list",
                    tableList.stream()
                            .map(
                                    tableStr -> {
                                        String[] splits = tableStr.split("\\.");
                                        if (splits.length == 2) {
                                            return tableStr;
                                        }
                                        if (splits.length == 3) {
                                            return String.join(".", splits[1], splits[2]);
                                        }
                                        throw new IllegalArgumentException(
                                                "Invalid table name: "
                                                        + tableStr
                                                        + " ,Postgres identifier is of the form schemaName.tableName");
                                    })
                            .collect(Collectors.joining(",")));
        }

        if (dbzProperties != null) {
            props.putAll(dbzProperties);
        }

        applyAuthoritativeConnectorProperties(props);

        return new PostgresSourceConfig(
                startupConfig,
                stopConfig,
                databaseList,
                tableList,
                splitSize,
                splitColumn,
                distributionFactorUpper,
                distributionFactorLower,
                sampleShardingThreshold,
                inverseSamplingRate,
                props,
                DRIVER_CLASS_NAME,
                hostname,
                port,
                username,
                password,
                originUrl,
                fetchSize,
                serverTimeZone,
                connectTimeoutMillis,
                connectMaxRetries,
                connectionPoolSize,
                exactlyOnce);
    }

    /**
     * Writes sslmode and publication options after {@code debezium{}} is merged so the SeaTunnel
     * options stay authoritative.
     *
     * <p>{@code database.sslmode} is written only when the SeaTunnel {@code sslmode} option is
     * explicitly set; otherwise it is left untouched so {@code debezium.database.sslmode} or the
     * Debezium default {@code disable} applies. The JDBC URL {@code sslmode} is intentionally not
     * inherited, keeping existing jobs on their previous SSL behavior. Publication properties are
     * written only when the matching SeaTunnel option is set.
     */
    private void applyAuthoritativeConnectorProperties(Properties props) {
        if (StringUtils.isNotEmpty(sslmode)) {
            props.setProperty("database.sslmode", sslmode);
        }
        if (StringUtils.isNotEmpty(publicationName)) {
            props.setProperty("publication.name", publicationName);
        }
        if (StringUtils.isNotEmpty(publicationAutocreateMode)) {
            props.setProperty("publication.autocreate.mode", publicationAutocreateMode);
        }
    }

    private static String validateSslMode(String sslMode) {
        String normalized = sslMode == null ? null : sslMode.trim().toLowerCase(Locale.ROOT);
        if (StringUtils.isEmpty(normalized)) {
            return null;
        }
        if (!SSL_MODES.contains(normalized)) {
            throw new IllegalArgumentException(
                    "Invalid sslmode '"
                            + sslMode
                            + "'. Valid values: disable, require, verify-ca, verify-full.");
        }
        return normalized;
    }

    private static String validatePublicationAutocreateMode(String mode) {
        String normalized = mode == null ? null : mode.trim().toLowerCase(Locale.ROOT);
        if (StringUtils.isEmpty(normalized)) {
            return null;
        }
        if (!PUBLICATION_AUTOCREATE_MODES.contains(normalized)) {
            throw new IllegalArgumentException(
                    "Invalid publication.autocreate.mode '"
                            + mode
                            + "'. Valid values: disabled, filtered, all_tables.");
        }
        return normalized;
    }
}
