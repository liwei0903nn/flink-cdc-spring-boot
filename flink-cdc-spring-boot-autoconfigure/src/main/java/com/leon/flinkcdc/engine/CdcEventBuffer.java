package com.leon.flinkcdc.engine;

import com.leon.flinkcdc.annotation.CaptureMode;
import com.leon.flinkcdc.core.EntityListener;
import com.leon.flinkcdc.core.UpdatePair;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

/**
 * Buffers CDC events for listeners operating in BATCH or TRANSACTION mode.
 * BATCH mode: Flushes when the buffer reaches batchSize or after batchInterval milliseconds.
 * TRANSACTION mode: Flushes when transaction boundary is detected (new transaction ID appears),
 * with a timeout safety net using batchInterval.
 */
@Slf4j
public class CdcEventBuffer {

    private final Map<EntityListener<?>, BufferState> buffers = new ConcurrentHashMap<>();
    private final Map<EntityListener<?>, TransactionBuffer> transactionBuffers = new ConcurrentHashMap<>();
    private final Map<EntityListener<?>, Long> transactionIntervals = new ConcurrentHashMap<>();
    private ScheduledExecutorService scheduler;

    /**
     * Start the periodic flush scheduler.
     */
    public void start() {
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "cdc-buffer-flush");
            t.setDaemon(true);
            return t;
        });
        log.info("CdcEventBuffer started");
    }

    /**
     * Shutdown the scheduler and flush remaining buffers.
     */
    public void shutdown() {
        if (scheduler != null) {
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        // Flush remaining BATCH buffers
        for (Map.Entry<EntityListener<?>, BufferState> entry : buffers.entrySet()) {
            flush(entry.getKey(), entry.getValue());
        }
        buffers.clear();
        // Flush remaining TRANSACTION buffers
        for (Map.Entry<EntityListener<?>, TransactionBuffer> entry : transactionBuffers.entrySet()) {
            flushTransactionBuffer(entry.getKey(), entry.getValue());
        }
        transactionBuffers.clear();
        log.info("CdcEventBuffer shut down");
    }

    /**
     * Registers a listener for buffering and schedules periodic flushes.
     */
    public void registerListener(CdcEventRouter.ListenerHolder holder) {
        EntityListener<?> listener = holder.getListener();
        int batchSize = holder.getAnnotation().batchSize();
        long batchInterval = holder.getAnnotation().batchInterval();
        CaptureMode mode = holder.getAnnotation().mode();

        if (mode == CaptureMode.BATCH) {
            BufferState state = new BufferState(batchSize);
            buffers.put(listener, state);

            if (scheduler != null && batchInterval > 0) {
                scheduler.scheduleAtFixedRate(() -> {
                    try {
                        flush(listener, state);
                    } catch (Exception e) {
                        log.error("Error during scheduled flush for {}", listener.getClass().getSimpleName(), e);
                    }
                }, batchInterval, batchInterval, TimeUnit.MILLISECONDS);
            }

            log.info("Registered BATCH buffer for {} (batchSize={}, batchInterval={}ms)",
                    listener.getClass().getSimpleName(), batchSize, batchInterval);
        } else if (mode == CaptureMode.TRANSACTION) {
            // For TRANSACTION mode, batchInterval is used as the transaction timeout
            transactionIntervals.put(listener, batchInterval);
            
            if (scheduler != null && batchInterval > 0) {
                // Schedule periodic check for transaction timeout
                scheduler.scheduleAtFixedRate(() -> {
                    try {
                        checkTransactionTimeout(listener, batchInterval);
                    } catch (Exception e) {
                        log.error("Error during transaction timeout check for {}", 
                                listener.getClass().getSimpleName(), e);
                    }
                }, batchInterval, batchInterval, TimeUnit.MILLISECONDS);
            }

            log.info("Registered TRANSACTION buffer for {} (transactionTimeout={}ms)",
                    listener.getClass().getSimpleName(), batchInterval);
        }
    }

    public void addInsert(CdcEventRouter.ListenerHolder holder, Object data) {
        BufferState state = buffers.get(holder.getListener());
        if (state == null) {
            registerListener(holder);
            state = buffers.get(holder.getListener());
        }
        synchronized (state) {
            state.insertBuffer.add(data);
            if (state.insertBuffer.size() >= state.batchSize) {
                flushInserts(holder.getListener(), state);
            }
        }
    }

    @SuppressWarnings("unchecked")
    public void addUpdate(CdcEventRouter.ListenerHolder holder, UpdatePair<?> pair) {
        BufferState state = buffers.get(holder.getListener());
        if (state == null) {
            registerListener(holder);
            state = buffers.get(holder.getListener());
        }
        synchronized (state) {
            state.updateBuffer.add(pair);
            if (state.updateBuffer.size() >= state.batchSize) {
                flushUpdates(holder.getListener(), state);
            }
        }
    }

    public void addDelete(CdcEventRouter.ListenerHolder holder, Object data) {
        BufferState state = buffers.get(holder.getListener());
        if (state == null) {
            registerListener(holder);
            state = buffers.get(holder.getListener());
        }
        synchronized (state) {
            state.deleteBuffer.add(data);
            if (state.deleteBuffer.size() >= state.batchSize) {
                flushDeletes(holder.getListener(), state);
            }
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void flush(EntityListener<?> listener, BufferState state) {
        synchronized (state) {
            flushInserts(listener, state);
            flushUpdates(listener, state);
            flushDeletes(listener, state);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void flushInserts(EntityListener<?> listener, BufferState state) {
        if (!state.insertBuffer.isEmpty()) {
            List batch = new ArrayList<>(state.insertBuffer);
            state.insertBuffer.clear();
            try {
                ((EntityListener) listener).onBatchInsert(batch);
                log.debug("Flushed {} inserts for {}", batch.size(), listener.getClass().getSimpleName());
            } catch (Exception e) {
                log.error("Error flushing inserts for {}", listener.getClass().getSimpleName(), e);
            }
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void flushUpdates(EntityListener<?> listener, BufferState state) {
        if (!state.updateBuffer.isEmpty()) {
            List batch = new ArrayList<>(state.updateBuffer);
            state.updateBuffer.clear();
            try {
                ((EntityListener) listener).onBatchUpdate(batch);
                log.debug("Flushed {} updates for {}", batch.size(), listener.getClass().getSimpleName());
            } catch (Exception e) {
                log.error("Error flushing updates for {}", listener.getClass().getSimpleName(), e);
            }
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void flushDeletes(EntityListener<?> listener, BufferState state) {
        if (!state.deleteBuffer.isEmpty()) {
            List batch = new ArrayList<>(state.deleteBuffer);
            state.deleteBuffer.clear();
            try {
                ((EntityListener) listener).onBatchDelete(batch);
                log.debug("Flushed {} deletes for {}", batch.size(), listener.getClass().getSimpleName());
            } catch (Exception e) {
                log.error("Error flushing deletes for {}", listener.getClass().getSimpleName(), e);
            }
        }
    }

    /**
     * Internal per-listener buffer state.
     */
    private static class BufferState {
        final int batchSize;
        final List<Object> insertBuffer = new ArrayList<>();
        final List<UpdatePair<?>> updateBuffer = new ArrayList<>();
        final List<Object> deleteBuffer = new ArrayList<>();

        BufferState(int batchSize) {
            this.batchSize = batchSize;
        }
    }

    /**
     * Internal per-listener transaction buffer state.
     */
    private static class TransactionBuffer {
        final String transactionId;
        final List<Object> insertBuffer = new ArrayList<>();
        final List<UpdatePair<?>> updateBuffer = new ArrayList<>();
        final List<Object> deleteBuffer = new ArrayList<>();
        final long createTime = System.currentTimeMillis();

        TransactionBuffer(String transactionId) {
            this.transactionId = transactionId;
        }

        boolean isEmpty() {
            return insertBuffer.isEmpty() && updateBuffer.isEmpty() && deleteBuffer.isEmpty();
        }
    }

    // ==================== TRANSACTION mode methods ====================

    /**
     * Adds an insert event to the transaction buffer.
     */
    public void addTransactionInsert(CdcEventRouter.ListenerHolder holder, Object data, String transactionId) {
        EntityListener<?> listener = holder.getListener();
        synchronized (transactionBuffers) {
            TransactionBuffer currentBuffer = transactionBuffers.get(listener);
            
            // Check if transaction boundary is crossed
            if (currentBuffer != null && !isSameTransaction(currentBuffer.transactionId, transactionId)) {
                // Flush the old transaction
                flushTransactionBuffer(listener, currentBuffer);
                currentBuffer = null;
            }
            
            // Create new buffer if needed
            if (currentBuffer == null) {
                currentBuffer = new TransactionBuffer(transactionId);
                transactionBuffers.put(listener, currentBuffer);
            }
            
            currentBuffer.insertBuffer.add(data);
        }
    }

    /**
     * Adds an update event to the transaction buffer.
     */
    public void addTransactionUpdate(CdcEventRouter.ListenerHolder holder, UpdatePair<?> pair, String transactionId) {
        EntityListener<?> listener = holder.getListener();
        synchronized (transactionBuffers) {
            TransactionBuffer currentBuffer = transactionBuffers.get(listener);
            
            // Check if transaction boundary is crossed
            if (currentBuffer != null && !isSameTransaction(currentBuffer.transactionId, transactionId)) {
                // Flush the old transaction
                flushTransactionBuffer(listener, currentBuffer);
                currentBuffer = null;
            }
            
            // Create new buffer if needed
            if (currentBuffer == null) {
                currentBuffer = new TransactionBuffer(transactionId);
                transactionBuffers.put(listener, currentBuffer);
            }
            
            currentBuffer.updateBuffer.add(pair);
        }
    }

    /**
     * Adds a delete event to the transaction buffer.
     */
    public void addTransactionDelete(CdcEventRouter.ListenerHolder holder, Object data, String transactionId) {
        EntityListener<?> listener = holder.getListener();
        synchronized (transactionBuffers) {
            TransactionBuffer currentBuffer = transactionBuffers.get(listener);
            
            // Check if transaction boundary is crossed
            if (currentBuffer != null && !isSameTransaction(currentBuffer.transactionId, transactionId)) {
                // Flush the old transaction
                flushTransactionBuffer(listener, currentBuffer);
                currentBuffer = null;
            }
            
            // Create new buffer if needed
            if (currentBuffer == null) {
                currentBuffer = new TransactionBuffer(transactionId);
                transactionBuffers.put(listener, currentBuffer);
            }
            
            currentBuffer.deleteBuffer.add(data);
        }
    }

    /**
     * Checks if two transaction IDs represent the same transaction.
     */
    private boolean isSameTransaction(String txId1, String txId2) {
        if (txId1 == null && txId2 == null) {
            return true;
        }
        if (txId1 == null || txId2 == null) {
            return false;
        }
        return txId1.equals(txId2);
    }

    /**
     * Checks for transaction timeout and flushes if necessary.
     */
    private void checkTransactionTimeout(EntityListener<?> listener, long timeout) {
        synchronized (transactionBuffers) {
            TransactionBuffer buffer = transactionBuffers.get(listener);
            if (buffer != null && !buffer.isEmpty()) {
                long age = System.currentTimeMillis() - buffer.createTime;
                if (age >= timeout) {
                    log.debug("Transaction timeout for {} (transactionId={}, age={}ms)",
                            listener.getClass().getSimpleName(), buffer.transactionId, age);
                    flushTransactionBuffer(listener, buffer);
                    transactionBuffers.remove(listener);
                }
            }
        }
    }

    /**
     * Flushes all events in a transaction buffer to the listener.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private void flushTransactionBuffer(EntityListener<?> listener, TransactionBuffer buffer) {
        if (buffer == null || buffer.isEmpty()) {
            return;
        }
        
        log.debug("Flushing transaction {} for {} (inserts={}, updates={}, deletes={})",
                buffer.transactionId, listener.getClass().getSimpleName(),
                buffer.insertBuffer.size(), buffer.updateBuffer.size(), buffer.deleteBuffer.size());
        
        // Flush inserts
        if (!buffer.insertBuffer.isEmpty()) {
            List batch = new ArrayList<>(buffer.insertBuffer);
            try {
                ((EntityListener) listener).onBatchInsert(batch);
            } catch (Exception e) {
                log.error("Error flushing transaction inserts for {}", listener.getClass().getSimpleName(), e);
            }
        }
        
        // Flush updates
        if (!buffer.updateBuffer.isEmpty()) {
            List batch = new ArrayList<>(buffer.updateBuffer);
            try {
                ((EntityListener) listener).onBatchUpdate(batch);
            } catch (Exception e) {
                log.error("Error flushing transaction updates for {}", listener.getClass().getSimpleName(), e);
            }
        }
        
        // Flush deletes
        if (!buffer.deleteBuffer.isEmpty()) {
            List batch = new ArrayList<>(buffer.deleteBuffer);
            try {
                ((EntityListener) listener).onBatchDelete(batch);
            } catch (Exception e) {
                log.error("Error flushing transaction deletes for {}", listener.getClass().getSimpleName(), e);
            }
        }
    }
}
