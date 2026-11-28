package com.vnpt.einvoice.gamification.event;

/**
 * Shared identifier and schema validation predicates used across REST ingress,
 * Kafka Streams topology, external-ledger processing, projector, and snapshot rebuilds.
 */
public final class EventValidation {

    public static final String ID_REGEX = "^[A-Za-z0-9._-]+$";
    public static final int MAX_ID_LENGTH = 64;
    private static final int MAX_DELTA_ID_LENGTH = 160;

    private EventValidation() {
    }

    public static boolean isValidId(String value) {
        if (value == null || value.isEmpty() || value.length() > MAX_ID_LENGTH) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean allowed = (c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '.'
                    || c == '_'
                    || c == '-';
            if (!allowed) {
                return false;
            }
        }
        return true;
    }

    public static boolean isValidInvoiceEvent(String key, InvoiceIssuedEvent event) {
        return event != null
                && InvoiceIssuedEvent.TYPE.equals(event.eventType())
                && event.schemaVersion() == InvoiceIssuedEvent.SCHEMA_VERSION
                && event.occurredAt() != null
                && isValidId(event.invoiceId())
                && isValidId(event.companyId())
                && key != null
                && key.equals(event.invoiceId());
    }

    public static boolean isValidDelta(CompanyRewardDelta delta) {
        return delta != null
                && delta.schemaVersion() == CompanyRewardDelta.SCHEMA_VERSION
                && delta.deltaId() != null
                && !delta.deltaId().isBlank()
                && delta.deltaId().length() <= MAX_DELTA_ID_LENGTH
                && isValidId(delta.companyId())
                && delta.deltaPoints() > 0L;
    }
}
