package com.leon.flinkcdc.core;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.ToString;

import java.io.Serializable;

/**
 * Internal representation of a parsed CDC change event.
 */
@Getter
@AllArgsConstructor
@ToString
public class CdcEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String databaseName;
    private final String tableName;
    private final CdcEventType eventType;
    private final String beforeJson;
    private final String afterJson;
    private final long timestamp;
    private final String transactionId;
}
