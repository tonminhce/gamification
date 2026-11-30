package com.vnpt.einvoice.gamification.exception;

public class OverloadException extends RuntimeException {

    private final int retryAfterSeconds;

    public OverloadException(String message) {
        this(message, 1);
    }

    public OverloadException(String message, int retryAfterSeconds) {
        super(message);
        this.retryAfterSeconds = Math.max(1, retryAfterSeconds);
    }

    public int retryAfterSeconds() {
        return retryAfterSeconds;
    }
}
