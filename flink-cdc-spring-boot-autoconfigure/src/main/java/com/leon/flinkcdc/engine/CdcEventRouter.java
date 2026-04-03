package com.leon.flinkcdc.engine;

import com.leon.flinkcdc.annotation.CaptureMode;
import com.leon.flinkcdc.annotation.CdcListener;
import com.leon.flinkcdc.core.*;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Routes {@link CdcEvent} instances to the appropriate {@link EntityListener} beans
 * based on database and table name matching.
 */
@Slf4j
public class CdcEventRouter {

    private static volatile CdcEventRouter INSTANCE;

    private final Map<String, List<ListenerHolder>> registry = new ConcurrentHashMap<>();
    private final ObjectMapper objectMapper;
    private CdcEventBuffer eventBuffer;

    public CdcEventRouter() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        INSTANCE = this;
    }

    public static CdcEventRouter getInstance() {
        return INSTANCE;
    }

    public void setEventBuffer(CdcEventBuffer eventBuffer) {
        this.eventBuffer = eventBuffer;
    }

    /**
     * Registers a listener. The @CdcListener annotation on the listener class
     * determines which database.table events are routed to it.
     */
    public void registerListener(EntityListener<?> listener) {
        CdcListener annotation = listener.getClass().getAnnotation(CdcListener.class);
        if (annotation == null) {
        log.warn("Listener {} has no @CdcListener annotation, skipping registration",
                    listener.getClass().getName());
            return;
        }

        String key = annotation.database() + "." + annotation.table();
        ListenerHolder holder = new ListenerHolder(listener, annotation);

        registry.computeIfAbsent(key, k -> new ArrayList<>()).add(holder);
        log.info("Registered CDC listener {} for {}", listener.getClass().getSimpleName(), key);
    }

    /**
     * Routes a CDC event to all matching listeners.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void route(CdcEvent event) {
        String key = event.getDatabaseName() + "." + event.getTableName();
        List<ListenerHolder> holders = registry.get(key);
        if (holders == null || holders.isEmpty()) {
            log.debug("No listener registered for {}", key);
            return;
        }

        for (ListenerHolder holder : holders) {
            try {
                EntityListener listener = holder.listener;
                Class<?> entityType = listener.getEntityType();
                CaptureMode mode = holder.annotation.mode();

                switch (event.getEventType()) {
                    case INSERT:
                    case READ:
                        Object insertData = deserialize(event.getAfterJson(), entityType);
                        if (insertData != null) {
                            if (mode == CaptureMode.TRANSACTION && eventBuffer != null) {
                                eventBuffer.addTransactionInsert(holder, insertData, event.getTransactionId());
                            } else if (mode == CaptureMode.BATCH && eventBuffer != null) {
                                eventBuffer.addInsert(holder, insertData);
                            } else {
                                listener.onInsert(insertData);
                            }
                        }
                        break;

                    case UPDATE:
                        Object beforeData = deserialize(event.getBeforeJson(), entityType);
                        Object afterData = deserialize(event.getAfterJson(), entityType);
                        if (afterData != null) {
                            if (mode == CaptureMode.TRANSACTION && eventBuffer != null) {
                                eventBuffer.addTransactionUpdate(holder, new UpdatePair(beforeData, afterData), event.getTransactionId());
                            } else if (mode == CaptureMode.BATCH && eventBuffer != null) {
                                eventBuffer.addUpdate(holder, new UpdatePair(beforeData, afterData));
                            } else {
                                listener.onUpdate(beforeData, afterData);
                            }
                        }
                        break;

                    case DELETE:
                        Object deleteData = deserialize(event.getBeforeJson(), entityType);
                        if (deleteData != null) {
                            if (mode == CaptureMode.TRANSACTION && eventBuffer != null) {
                                eventBuffer.addTransactionDelete(holder, deleteData, event.getTransactionId());
                            } else if (mode == CaptureMode.BATCH && eventBuffer != null) {
                                eventBuffer.addDelete(holder, deleteData);
                            } else {
                                listener.onDelete(deleteData);
                            }
                        }
                        break;
                }
            } catch (Exception e) {
                log.error("Error routing event {} to listener {}", event,
                        holder.listener.getClass().getSimpleName(), e);
            }
        }
    }

    private Object deserialize(String json, Class<?> type) {
        if (json == null || json.isEmpty()) {
            return null;
        }
        try {
            return objectMapper.readValue(json, type);
        } catch (Exception e) {
            log.error("Failed to deserialize JSON to {}: {}", type.getSimpleName(), json, e);
            return null;
        }
    }

    /**
     * Internal holder that pairs a listener with its annotation metadata.
     */
    @Getter
    @AllArgsConstructor
    public static class ListenerHolder implements Serializable {
        private static final long serialVersionUID = 1L;

        private final EntityListener<?> listener;
        private final CdcListener annotation;
    }
}
