package com.leon.flinkcdc.annotation;

import org.springframework.stereotype.Component;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a class as a CDC event listener for a specific database table.
 * The annotated class must extend {@link com.leon.flinkcdc.core.EntityListener}.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Component
public @interface CdcListener {

    /**
     * Database name to listen on.
     */
    String database();

    /**
     * Table name to listen on.
     */
    String table();

    /**
     * Capture mode: SINGLE or BATCH.
     */
    CaptureMode mode() default CaptureMode.SINGLE;

    /**
     * Maximum number of events to buffer before flushing (BATCH mode only).
     */
    int batchSize() default 100;

    /**
     * Maximum time in milliseconds to wait before flushing the buffer (BATCH mode only).
     */
    long batchInterval() default 5000;
}
