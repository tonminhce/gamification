package com.vnpt.einvoice.gamification.exception;

/**
 * Thrown when an operation conflicts with an active concurrent operation (e.g. an ongoing DR rebuild).
 */
public class ConflictException extends RuntimeException {
    public ConflictException(String message) {
        super(message);
    }

    public ConflictException(String message, Throwable cause) {
        super(message, cause);
    }
}
