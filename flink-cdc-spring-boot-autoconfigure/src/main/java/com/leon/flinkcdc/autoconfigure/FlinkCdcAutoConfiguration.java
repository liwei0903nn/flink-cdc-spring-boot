package com.leon.flinkcdc.autoconfigure;

import com.leon.flinkcdc.core.EntityListener;
import com.leon.flinkcdc.engine.CdcEventBuffer;
import com.leon.flinkcdc.engine.CdcEventRouter;
import com.leon.flinkcdc.engine.FlinkCdcEngine;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import java.util.Collections;
import java.util.List;

/**
 * Spring Boot auto-configuration for Flink CDC.
 */
@AutoConfiguration
@ConditionalOnClass({StreamExecutionEnvironment.class})
@EnableConfigurationProperties(FlinkCdcProperties.class)
@ConditionalOnProperty(prefix = "flink.cdc", name = "enabled", havingValue = "true", matchIfMissing = true)
public class FlinkCdcAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public CdcEventRouter cdcEventRouter() {
        return new CdcEventRouter();
    }

    @Bean
    @ConditionalOnMissingBean
    public CdcEventBuffer cdcEventBuffer() {
        return new CdcEventBuffer();
    }

    @Bean
    @ConditionalOnMissingBean
    public FlinkCdcEngine flinkCdcEngine(FlinkCdcProperties properties,
                                          List<EntityListener<?>> listeners,
                                          CdcEventRouter router,
                                          CdcEventBuffer buffer) {
        // If no listeners found, pass empty list (engine will start but do nothing useful)
        if (listeners == null) {
            listeners = Collections.emptyList();
        }
        return new FlinkCdcEngine(properties, listeners, router, buffer);
    }
}
