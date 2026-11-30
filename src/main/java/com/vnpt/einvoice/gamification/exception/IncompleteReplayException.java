package com.vnpt.einvoice.gamification.exception;

/**
 * Thrown during disaster-recovery rebuild if replay exits without reaching target end offsets
 * across all topic partitions.
 */
public class IncompleteReplayException extends IllegalStateException {

    public IncompleteReplayException(String message) {
        super(message);
    }
}
