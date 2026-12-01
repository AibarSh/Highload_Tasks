package sis4.resilience;

public final class BulkheadFullException extends RuntimeException {
    public BulkheadFullException(String name) { super("bulkhead '" + name + "' is full"); }
}
