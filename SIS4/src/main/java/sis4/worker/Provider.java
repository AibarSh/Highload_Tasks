package sis4.worker;

import sis4.db.Db;

/** The external email/push provider (SIS #1: 2.8 s of the latency budget). */
public interface Provider {
    final class ProviderException extends Exception {
        public final boolean permanent;
        public ProviderException(String m, boolean permanent) { super(m); this.permanent = permanent; }
    }
    /** @return the provider's message id */
    String send(Db.Delivery d) throws ProviderException, InterruptedException;
}
