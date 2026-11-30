package com.vnpt.einvoice.gamification.exception;

/**
 * Thrown during disaster-recovery rebuild when Kafka retention has already pruned records
 * needed after a snapshot barrier (fail-closed instead of silent data loss).
 */
public class DataLossDetectedException extends IllegalStateException {

    public DataLossDetectedException(String message) {
        super(message);
    }
}
