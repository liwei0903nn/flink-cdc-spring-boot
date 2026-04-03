package com.leon.flinkcdc.engine;

import com.leon.flinkcdc.annotation.CaptureMode;
import com.leon.flinkcdc.annotation.CdcListener;
import com.leon.flinkcdc.autoconfigure.FlinkCdcProperties;
import com.leon.flinkcdc.core.CdcEvent;
import com.leon.flinkcdc.core.EntityListener;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSourceBuilder;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.SmartLifecycle;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Core CDC engine that manages the Flink execution environment and CDC pipeline lifecycle.
 * Implements {@link SmartLifecycle} for Spring-managed start/stop.
 */
@Slf4j
@RequiredArgsConstructor
public class FlinkCdcEngine implements SmartLifecycle {

    private final FlinkCdcProperties properties;
    private final List<EntityListener<?>> listeners;
    private final CdcEventRouter router;
    private final CdcEventBuffer buffer;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private ExecutorService executorService;

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            log.warn("FlinkCdcEngine is already running");
            return;
        }

        log.info("Starting FlinkCdcEngine...");

        // Register all listeners with the router
        boolean hasBatchListener = false;
        for (EntityListener<?> listener : listeners) {
            router.registerListener(listener);
            CdcListener ann = listener.getClass().getAnnotation(CdcListener.class);
            if (ann != null && (ann.mode() == CaptureMode.BATCH || ann.mode() == CaptureMode.TRANSACTION)) {
                hasBatchListener = true;
            }
        }

        // Start the event buffer if any listener uses BATCH or TRANSACTION mode
        if (hasBatchListener) {
            router.setEventBuffer(buffer);
            buffer.start();
            // Register batch/transaction listeners with the buffer
            for (EntityListener<?> listener : listeners) {
                CdcListener ann = listener.getClass().getAnnotation(CdcListener.class);
                if (ann != null && (ann.mode() == CaptureMode.BATCH || ann.mode() == CaptureMode.TRANSACTION)) {
                    buffer.registerListener(new CdcEventRouter.ListenerHolder(listener, ann));
                }
            }
        }

        // Start Flink job in a separate thread
        executorService = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "flink-cdc-engine");
            t.setDaemon(true);
            return t;
        });

        executorService.submit(() -> {
            try {
                runFlinkJob();
            } catch (Exception e) {
                log.error("Flink CDC job failed", e);
                running.set(false);
            }
        });

        log.info("FlinkCdcEngine started successfully");
    }

    private void runFlinkJob() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment();
        env.setParallelism(properties.getParallelism());

        if (properties.getCheckpointInterval() > 0) {
            env.enableCheckpointing(properties.getCheckpointInterval());
        }

        // Build source based on configuration
        FlinkCdcProperties.SourceType sourceType = properties.getSourceType();
        switch (sourceType) {
            case MYSQL:
                startMySqlPipeline(env);
                break;
            case POSTGRES:
                startPostgresPipeline(env);
                break;
            default:
                throw new IllegalArgumentException("Unsupported source type: " + sourceType);
        }
    }

    private void startMySqlPipeline(StreamExecutionEnvironment env) throws Exception {
        FlinkCdcProperties.MysqlConfig mysql = properties.getMysql();
        log.info("Building MySQL CDC source for {}:{}/{}", mysql.getHostname(), mysql.getPort(),
                mysql.getDatabaseList());

        String[] databases = mysql.getDatabaseList().split(",");
        String[] tables = mysql.getTableList().split(",");

        MySqlSourceBuilder<CdcEvent> builder = MySqlSource.<CdcEvent>builder()
                .hostname(mysql.getHostname())
                .port(mysql.getPort())
                .databaseList(databases)
                .tableList(tables)
                .username(mysql.getUsername())
                .password(mysql.getPassword())
                .deserializer(new CdcEventDeserializer());

        if (mysql.getServerId() != null) {
            builder.serverId(String.valueOf(mysql.getServerId()));
        }

        MySqlSource<CdcEvent> source = builder.build();

        DataStreamSource<CdcEvent> stream = env.fromSource(
                source, WatermarkStrategy.noWatermarks(), "MySQL CDC Source");

        // Route events to listeners via a sink function
        stream.addSink(new CdcEventSinkFunction());

        env.execute("Flink CDC - MySQL");
    }

    private void startPostgresPipeline(StreamExecutionEnvironment env) throws Exception {
        // PostgreSQL support placeholder
        log.warn("PostgreSQL CDC pipeline is not yet implemented");
        throw new UnsupportedOperationException("PostgreSQL CDC is not yet implemented");
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        log.info("Stopping FlinkCdcEngine...");

        buffer.shutdown();

        if (executorService != null) {
            executorService.shutdownNow();
            try {
                if (!executorService.awaitTermination(15, TimeUnit.SECONDS)) {
                    log.warn("FlinkCdcEngine executor did not terminate in time");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        log.info("FlinkCdcEngine stopped");
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE; // Start last, stop first
    }

    @Override
    public boolean isAutoStartup() {
        return properties.isEnabled();
    }

    /**
     * A Flink SinkFunction that routes CdcEvent to the CdcEventRouter.
     * Uses singleton pattern to access the router after deserialization.
     */
    private static class CdcEventSinkFunction implements SinkFunction<CdcEvent> {
        private static final long serialVersionUID = 1L;

        CdcEventSinkFunction() {
        }

        @Override
        public void invoke(CdcEvent value, Context context) {
            CdcEventRouter router = CdcEventRouter.getInstance();
            if (router != null) {
                router.route(value);
            }
        }
    }
}
