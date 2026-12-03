/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.sqlserver;

import io.debezium.DebeziumException;
import io.debezium.bean.StandardBeanNames;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.config.Field;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.common.BaseSourceTask;
import io.debezium.connector.common.DebeziumHeaderProducer;
import io.debezium.connector.sqlserver.metrics.SqlServerMetricsFactory;
import io.debezium.document.DocumentReader;
import io.debezium.jdbc.DefaultMainConnectionProvidingConnectionFactory;
import io.debezium.jdbc.MainConnectionProvidingConnectionFactory;
import io.debezium.pipeline.ChangeEventSourceCoordinator;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.notification.NotificationService;
import io.debezium.pipeline.signal.SignalProcessor;
import io.debezium.pipeline.spi.Offsets;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaFactory;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.snapshot.SnapshotterService;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.debezium.util.Clock;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The main task executing streaming from SQL Server. Responsible for lifecycle management the
 * streaming code.
 *
 * @author Jiri Pechanec
 */
public class SqlServerConnectorTask
        extends BaseSourceTask<SqlServerPartition, SqlServerOffsetContext> {

    private static final Logger LOGGER = LoggerFactory.getLogger(SqlServerConnectorTask.class);
    private static final String CONTEXT_NAME = "sql-server-connector-task";

    private final Object startupLock = new Object();
    // Both flags are guarded by startupLock, which is never held during JDBC I/O.
    private boolean startupCancelled;
    private boolean startupInProgress;
    private TaskConnections connections;
    private volatile SqlServerTaskContext taskContext;
    private volatile ChangeEventQueue<DataChangeEvent> queue;
    private volatile SqlServerConnection dataConnection;
    private volatile SqlServerConnection metadataConnection;
    private volatile SqlServerErrorHandler errorHandler;
    private volatile SqlServerDatabaseSchema schema;

    @Override
    public String version() {
        return Module.version();
    }

    @Override
    public ChangeEventSourceCoordinator<SqlServerPartition, SqlServerOffsetContext> start(
            Configuration config) {
        try {
            return startTask(config);
        } finally {
            synchronized (startupLock) {
                startupInProgress = false;
            }
        }
    }

    private ChangeEventSourceCoordinator<SqlServerPartition, SqlServerOffsetContext> startTask(
            Configuration config) {
        final Clock clock = Clock.system();

        // By default do not load whole result sets into memory
        config =
                config.edit()
                        .withDefault(
                                CommonConnectorConfig.DRIVER_CONFIG_PREFIX + "responseBuffering",
                                "adaptive")
                        .withDefault(
                                CommonConnectorConfig.DRIVER_CONFIG_PREFIX + "fetchSize", 10_000)
                        .build();

        final SqlServerConnectorConfig connectorConfig = new SqlServerConnectorConfig(config);
        final TopicNamingStrategy<TableId> topicNamingStrategy =
                connectorConfig.getTopicNamingStrategy(
                        CommonConnectorConfig.TOPIC_NAMING_STRATEGY, true);
        final SchemaNameAdjuster schemaNameAdjuster = connectorConfig.schemaNameAdjuster();
        final SqlServerValueConverters valueConverters =
                new SqlServerValueConverters(
                        connectorConfig.getDecimalMode(),
                        connectorConfig.getTemporalPrecisionMode(),
                        connectorConfig.binaryHandlingMode());

        final TaskConnections taskConnections =
                new TaskConnections(connectorConfig, valueConverters);
        MainConnectionProvidingConnectionFactory<SqlServerConnection> connectionFactory =
                new DefaultMainConnectionProvidingConnectionFactory<>(
                        () -> taskConnections.create(connectorConfig.getOptionRecompile()));
        synchronized (startupLock) {
            if (startupCancelled) {
                throw new ConnectException("SQL Server task startup was cancelled");
            }
            connections = taskConnections;
            dataConnection = connectionFactory.mainConnection();
            metadataConnection = taskConnections.create(false);
            startupInProgress = true;
        }
        this.schema =
                new SqlServerDatabaseSchema(
                        connectorConfig,
                        metadataConnection.getDefaultValueConverter(),
                        valueConverters,
                        topicNamingStrategy,
                        schemaNameAdjuster);
        this.schema.initializeStorage();
        taskContext = new SqlServerTaskContext(connectorConfig, schema);

        Offsets<SqlServerPartition, SqlServerOffsetContext> offsets =
                getPreviousOffsets(
                        new SqlServerPartition.Provider(connectorConfig),
                        new SqlServerOffsetContext.Loader(connectorConfig));

        // Manual Bean Registration
        connectorConfig.getBeanRegistry().add(StandardBeanNames.CONFIGURATION, config);
        connectorConfig.getBeanRegistry().add(StandardBeanNames.CONNECTOR_CONFIG, connectorConfig);
        connectorConfig.getBeanRegistry().add(StandardBeanNames.DATABASE_SCHEMA, schema);
        connectorConfig
                .getBeanRegistry()
                .add(StandardBeanNames.JDBC_CONNECTION, metadataConnection);
        connectorConfig.getBeanRegistry().add(StandardBeanNames.VALUE_CONVERTER, valueConverters);
        connectorConfig.getBeanRegistry().add(StandardBeanNames.OFFSETS, offsets);
        connectorConfig
                .getBeanRegistry()
                .add(StandardBeanNames.CDC_SOURCE_TASK_CONTEXT, taskContext);

        // Service providers
        registerServiceProviders(connectorConfig.getServiceRegistry());

        final SnapshotterService snapshotterService =
                connectorConfig.getServiceRegistry().tryGetService(SnapshotterService.class);

        validateSchemaHistory(
                connectorConfig,
                dataConnection::validateLogPosition,
                offsets,
                schema,
                snapshotterService.getSnapshotter());

        // Set up the task record queue ...
        this.queue =
                new ChangeEventQueue.Builder<DataChangeEvent>()
                        .pollInterval(connectorConfig.getPollInterval())
                        .maxBatchSize(connectorConfig.getMaxBatchSize())
                        .maxQueueSize(connectorConfig.getMaxQueueSize())
                        .maxQueueSizeInBytes(connectorConfig.getMaxQueueSizeInBytes())
                        .loggingContextSupplier(
                                () -> taskContext.configureLoggingContext(CONTEXT_NAME))
                        .build();

        errorHandler = new SqlServerErrorHandler(connectorConfig, queue, errorHandler);

        final SqlServerEventMetadataProvider metadataProvider =
                new SqlServerEventMetadataProvider();

        SignalProcessor<SqlServerPartition, SqlServerOffsetContext> signalProcessor =
                new SignalProcessor<>(
                        SqlServerConnector.class,
                        connectorConfig,
                        Map.of(),
                        getAvailableSignalChannels(),
                        DocumentReader.defaultReader(),
                        offsets);

        final EventDispatcher<SqlServerPartition, TableId> dispatcher =
                new EventDispatcher<>(
                        connectorConfig,
                        topicNamingStrategy,
                        schema,
                        queue,
                        connectorConfig.getTableFilters().dataCollectionFilter(),
                        DataChangeEvent::new,
                        metadataProvider,
                        connectorConfig.createHeartbeat(
                                topicNamingStrategy,
                                schemaNameAdjuster,
                                connectionFactory::newConnection,
                                exception -> {
                                    final String sqlErrorId = exception.getMessage();
                                    throw new DebeziumException(
                                            "Could not execute heartbeat action query (Error: "
                                                    + sqlErrorId
                                                    + ")",
                                            exception);
                                }),
                        schemaNameAdjuster,
                        signalProcessor,
                        connectorConfig
                                .getServiceRegistry()
                                .tryGetService(DebeziumHeaderProducer.class));

        NotificationService<SqlServerPartition, SqlServerOffsetContext> notificationService =
                new NotificationService<>(
                        getNotificationChannels(),
                        connectorConfig,
                        SchemaFactory.get(),
                        dispatcher::enqueueNotification);

        ChangeEventSourceCoordinator<SqlServerPartition, SqlServerOffsetContext> coordinator =
                new SqlServerChangeEventSourceCoordinator(
                        offsets,
                        errorHandler,
                        SqlServerConnector.class,
                        connectorConfig,
                        new SqlServerChangeEventSourceFactory(
                                connectorConfig,
                                connectionFactory,
                                metadataConnection,
                                errorHandler,
                                dispatcher,
                                clock,
                                schema,
                                notificationService,
                                snapshotterService),
                        new SqlServerMetricsFactory(offsets.getPartitions()),
                        dispatcher,
                        schema,
                        clock,
                        signalProcessor,
                        notificationService,
                        snapshotterService) {
                    @Override
                    protected void onSnapshotExecutorInterrupted() {
                        taskConnections.forceClose();
                    }

                    @Override
                    public synchronized void stop() throws InterruptedException {
                        super.stop();
                        // Snapshot workers can exit independently of the coordinator.
                        if (streamingSource == null) {
                            taskConnections.forceClose();
                        }
                    }
                };

        coordinator.start(taskContext, this.queue, metadataProvider);

        return coordinator;
    }

    @Override
    protected String connectorName() {
        return Module.name();
    }

    @Override
    public List<SourceRecord> doPoll() throws InterruptedException {
        final List<DataChangeEvent> records = queue.poll();

        return records.stream().map(DataChangeEvent::getRecord).collect(Collectors.toList());
    }

    @Override
    protected Optional<ErrorHandler> getErrorHandler() {
        return Optional.of(errorHandler);
    }

    @Override
    protected void resetErrorHandlerRetriesIfNeeded(List<SourceRecord> records) {
        // Reset the retries if all partitions have streamed without exceptions at least once after
        // a restart
        if (coordinator.getErrorHandler().getRetries() > 0
                && ((SqlServerChangeEventSourceCoordinator) coordinator)
                        .firstStreamingIterationCompletedSuccessfully()) {
            coordinator.getErrorHandler().resetRetries();
        }
    }

    /** Cancel JDBC work in start(), which can be holding the source task's lifecycle lock. */
    public void cancelStartup() {
        TaskConnections starting;
        synchronized (startupLock) {
            startupCancelled = true;
            if (!startupInProgress) {
                return;
            }
            starting = connections;
        }
        starting.forceClose();
    }

    /** Tracks JDBC handles used by the task, including parallel snapshot and heartbeat workers. */
    private static final class TaskConnections {
        private final SqlServerConnectorConfig config;
        private final SqlServerValueConverters converters;
        private final Set<SqlServerConnection> active = new HashSet<>();
        private boolean stopped;

        TaskConnections(SqlServerConnectorConfig config, SqlServerValueConverters converters) {
            this.config = config;
            this.converters = converters;
        }

        SqlServerConnection create(boolean optionRecompile) {
            return new SqlServerConnection(
                    config,
                    converters,
                    config.getSkippedOperations(),
                    config.useSingleDatabase(),
                    optionRecompile) {
                @Override
                public synchronized Connection connection(boolean executeOnConnect)
                        throws SQLException {
                    register(this);
                    return super.connection(executeOnConnect);
                }

                @Override
                public synchronized void reconnect() throws SQLException {
                    register(this);
                    super.reconnect();
                }

                @Override
                public synchronized void close() throws SQLException {
                    try {
                        if (!isForceClosed()) {
                            super.close();
                        }
                    } finally {
                        unregister(this);
                    }
                }
            };
        }

        private synchronized void register(SqlServerConnection connection) throws SQLException {
            if (stopped) {
                throw new SQLException("SQL Server task connections have been stopped");
            }
            active.add(connection);
        }

        private synchronized void unregister(SqlServerConnection connection) {
            active.remove(connection);
        }

        void forceClose() {
            List<SqlServerConnection> toAbort;
            synchronized (this) {
                stopped = true;
                toAbort = List.copyOf(active);
                active.clear();
            }
            for (SqlServerConnection connection : toAbort) {
                connection.forceClose("task");
            }
        }
    }

    @Override
    protected void doStop() {
        // BaseSourceTask keeps the coordinator when its stop throws. The worker may still be
        // holding a connection monitor in that case.
        if (coordinator != null && connections != null) {
            connections.forceClose();
        }
        try {
            if (dataConnection != null && !dataConnection.isForceClosed()) {
                dataConnection.close();
            }
        } catch (SQLException e) {
            LOGGER.error("Exception while closing JDBC connection", e);
        }

        try {
            if (metadataConnection != null && !metadataConnection.isForceClosed()) {
                metadataConnection.close();
            }
        } catch (SQLException e) {
            LOGGER.error("Exception while closing JDBC metadata connection", e);
        }

        if (schema != null) {
            schema.close();
        }
    }

    @Override
    protected Iterable<Field> getAllConfigurationFields() {
        return SqlServerConnectorConfig.ALL_FIELDS;
    }
}
