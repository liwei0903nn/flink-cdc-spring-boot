package com.leon.flinkcdc.core;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

/**
 * Types of CDC change events corresponding to Debezium operation codes.
 */
@Getter
@RequiredArgsConstructor
public enum CdcEventType {

    INSERT("c"),
    UPDATE("u"),
    DELETE("d"),
    READ("r");

    private final String code;

    /**
     * Resolve a CdcEventType from a Debezium operation code.
     */
    public static CdcEventType fromCode(String code) {
        for (CdcEventType type : values()) {
            if (type.code.equals(code)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown CDC event code: " + code);
    }
}
