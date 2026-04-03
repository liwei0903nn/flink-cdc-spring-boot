package com.leon.flinkcdc.engine;

import com.leon.flinkcdc.core.CdcEvent;
import com.leon.flinkcdc.core.CdcEventType;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import java.util.HashMap;
import java.util.Map;

/**
 * Deserializes Debezium {@link SourceRecord} into {@link CdcEvent}.
 */
@Slf4j
public class CdcEventDeserializer implements DebeziumDeserializationSchema<CdcEvent> {

    private static final long serialVersionUID = 1L;

    private transient ObjectMapper objectMapper;

    private ObjectMapper getObjectMapper() {
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }
        return objectMapper;
    }

    @Override
    public void deserialize(SourceRecord record, Collector<CdcEvent> out) throws Exception {
        try {
            Struct value = (Struct) record.value();
            if (value == null) {
                return;
            }

            // Extract operation type
            String op = value.getString("op");
            if (op == null) {
                return;
            }
            CdcEventType eventType = CdcEventType.fromCode(op);

            // Extract source metadata (database and table name)
            Struct source = value.getStruct("source");
            String databaseName = source != null ? source.getString("db") : "";
            String tableName = source != null ? source.getString("table") : "";

            // Extract timestamp
            Long tsMs = value.getInt64("ts_ms");
            long timestamp = tsMs != null ? tsMs : System.currentTimeMillis();

            // Extract before and after data
            String beforeJson = structToJson(value.getStruct("before"));
            String afterJson = structToJson(value.getStruct("after"));

            // Extract transaction ID: prefer GTID, fallback to file:pos
            String transactionId = extractTransactionId(source);

            CdcEvent event = new CdcEvent(databaseName, tableName, eventType,
                    beforeJson, afterJson, timestamp, transactionId);
            out.collect(event);

        } catch (Exception e) {
            log.error("Failed to deserialize CDC record: {}", record, e);
        }
    }

    /**
     * Converts a Kafka Connect Struct to a JSON string.
     */
    private String structToJson(Struct struct) {
        if (struct == null) {
            return null;
        }
        try {
            Map<String, Object> map = new HashMap<>();
            for (Field field : struct.schema().fields()) {
                Object val = struct.get(field);
                map.put(field.name(), val);
            }
            return getObjectMapper().writeValueAsString(map);
        } catch (Exception e) {
            log.warn("Failed to convert Struct to JSON", e);
            return null;
        }
    }

    /**
     * Extracts transaction ID from the source Struct.
     * Prefers GTID (MySQL specific), falls back to binlog file:pos combination.
     */
    private String extractTransactionId(Struct source) {
        if (source == null) {
            return null;
        }
        
        // Try to get GTID (MySQL specific)
        try {
            String gtid = source.getString("gtid");
            if (gtid != null && !gtid.isEmpty()) {
                return gtid;
            }
        } catch (Exception ignored) {
            // Field may not exist
        }
        
        // Fallback: use binlog file + pos
        try {
            String file = source.getString("file");
            Long pos = source.getInt64("pos");
            if (file != null && pos != null) {
                return file + ":" + pos;
            }
        } catch (Exception ignored) {
            // Fields may not exist
        }
        
        return null;
    }

    @Override
    public TypeInformation<CdcEvent> getProducedType() {
        return TypeInformation.of(CdcEvent.class);
    }
}
