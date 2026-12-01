package sis4.resilience;

public final class CircuitOpenException extends RuntimeException {
    public CircuitOpenException(String name) { super("circuit '" + name + "' is open"); }
}
