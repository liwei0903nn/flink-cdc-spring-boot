package com.leon.flinkcdc.core;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.ToString;

/**
 * Holds the before and after images of an update event.
 *
 * @param <T> entity type
 */
@Getter
@AllArgsConstructor
@ToString
public class UpdatePair<T> {

    private final T before;
    private final T after;
}
