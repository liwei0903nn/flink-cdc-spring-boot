package com.leon.flinkcdc.annotation;

/**
 * CDC data capture mode.
 */
public enum CaptureMode {
    /**
     * Process change events one by one.
     */
    SINGLE,
    /**
     * Buffer change events and process them in batches.
     */
    BATCH,
    /**
     * Buffer change events by transaction boundary and process them in batches.
     * Events within the same transaction are grouped together.
     */
    TRANSACTION
}
