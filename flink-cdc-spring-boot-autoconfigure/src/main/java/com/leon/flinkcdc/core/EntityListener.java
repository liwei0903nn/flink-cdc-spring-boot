package com.leon.flinkcdc.core;

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.List;

/**
 * Abstract base class for CDC entity listeners.
 * Subclasses should override the methods they are interested in.
 *
 * @param <T> the entity type this listener handles
 */
public abstract class EntityListener<T> {

    private volatile Class<T> entityType;

    // ==================== Single mode ====================

    /**
     * Called when a new row is inserted.
     */
    public void onInsert(T data) {
    }

    /**
     * Called when a row is updated, providing both the old and new values.
     */
    public void onUpdate(T before, T after) {
    }

    /**
     * Called when a row is deleted.
     */
    public void onDelete(T data) {
    }

    // ==================== Batch mode ====================

    /**
     * Called with a batch of inserted rows. Default delegates to {@link #onInsert(Object)}.
     */
    public void onBatchInsert(List<T> dataList) {
        dataList.forEach(this::onInsert);
    }

    /**
     * Called with a batch of updated rows. Default delegates to {@link #onUpdate(Object, Object)}.
     */
    public void onBatchUpdate(List<UpdatePair<T>> pairs) {
        pairs.forEach(p -> onUpdate(p.getBefore(), p.getAfter()));
    }

    /**
     * Called with a batch of deleted rows. Default delegates to {@link #onDelete(Object)}.
     */
    public void onBatchDelete(List<T> dataList) {
        dataList.forEach(this::onDelete);
    }

    // ==================== Type resolution ====================

    /**
     * Returns the entity class resolved from the generic type parameter.
     */
    @SuppressWarnings("unchecked")
    public Class<T> getEntityType() {
        if (entityType == null) {
            synchronized (this) {
                if (entityType == null) {
                    Type superClass = getClass().getGenericSuperclass();
                    if (superClass instanceof ParameterizedType parameterizedType) {
                        Type[] typeArgs = parameterizedType.getActualTypeArguments();
                        if (typeArgs.length > 0 && typeArgs[0] instanceof Class) {
                            entityType = (Class<T>) typeArgs[0];
                        }
                    }
                    if (entityType == null) {
                        throw new IllegalStateException(
                                "Cannot resolve entity type for " + getClass().getName()
                                        + ". Make sure the class directly extends EntityListener<ConcreteType>.");
                    }
                }
            }
        }
        return entityType;
    }
}
