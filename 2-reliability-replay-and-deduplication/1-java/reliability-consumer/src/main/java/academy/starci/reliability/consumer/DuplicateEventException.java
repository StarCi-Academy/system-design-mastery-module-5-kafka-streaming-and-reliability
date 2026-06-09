package academy.starci.reliability.consumer;

/**
 * Signals a duplicate clientMessageId detected by Redis SETNX.
 * (EN: Thrown when Redis SETNX returns false — the message was already processed.)
 * The listener catches this and returns normally (commits offset) instead of retrying.
 */
public class DuplicateEventException extends RuntimeException {

    /** The duplicated id — useful for log context. */
    private final String clientMessageId;

    /**
     * @param clientMessageId the id already seen
     */
    public DuplicateEventException(String clientMessageId) {
        super("Duplicate clientMessageId: " + clientMessageId);
        this.clientMessageId = clientMessageId;
    }

    public String getClientMessageId() { return clientMessageId; }
}
