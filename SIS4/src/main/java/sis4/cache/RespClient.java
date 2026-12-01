package sis4.cache;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Minimal Redis client speaking RESP2 over pooled TCP connections (no external library needed).
 * Replies: simple string -> String, integer -> Long, bulk -> byte[], array -> List, nil -> null, error -> RedisException.
 * Every socket has connect/read timeouts: a hung Redis must turn into a fast error, never into a hung request thread.
 */
public final class RespClient implements AutoCloseable {
    /** Error reply from the server (the connection itself is still healthy). */
    public static final class RedisException extends IOException {
        public RedisException(String m) { super(m); }
    }

    /** Local pool exhausted = THIS process is overloaded, not Redis broken: circuit breakers must not count it as a dependency failure. */
    public static final class PoolExhaustedException extends IOException {
        public PoolExhaustedException() { super("redis pool exhausted"); }
    }

    private static final class Conn {
        final Socket socket; final InputStream in; final OutputStream out;
        Conn(Socket s) throws IOException { socket = s; in = new BufferedInputStream(s.getInputStream(), 16 * 1024); out = s.getOutputStream(); }
    }

    private final String host;
    private final int port, maxConns, connectTimeoutMs, soTimeoutMs, borrowTimeoutMs;
    private final ArrayBlockingQueue<Conn> idle;
    private final AtomicInteger created = new AtomicInteger();
    private volatile boolean closed;

    public RespClient(String host, int port, int maxConns, int connectTimeoutMs, int soTimeoutMs, int borrowTimeoutMs) {
        this.host = host; this.port = port; this.maxConns = maxConns; this.connectTimeoutMs = connectTimeoutMs;
        this.soTimeoutMs = soTimeoutMs; this.borrowTimeoutMs = borrowTimeoutMs;
        this.idle = new ArrayBlockingQueue<>(maxConns);
    }

    // ------------------------------------------------------------------ connection pool
    private Conn connect() throws IOException {
        Socket s = new Socket();
        try {
            s.setTcpNoDelay(true);
            s.connect(new InetSocketAddress(host, port), connectTimeoutMs);
            return new Conn(s);
        } catch (IOException e) {
            try { s.close(); } catch (IOException ignored) { }
            throw e;
        }
    }

    private Conn borrow() throws IOException {
        if (closed) throw new IOException("redis client closed");
        Conn c = idle.poll();
        if (c != null) return c;
        if (created.incrementAndGet() <= maxConns) {
            try { return connect(); } catch (IOException e) { created.decrementAndGet(); throw e; }
        }
        created.decrementAndGet();
        try { c = idle.poll(borrowTimeoutMs, TimeUnit.MILLISECONDS); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException("interrupted"); }
        if (c == null) throw new PoolExhaustedException();
        return c;
    }

    private void release(Conn c) { if (closed || !idle.offer(c)) discard(c); }

    private void discard(Conn c) {
        created.decrementAndGet();
        try { c.socket.close(); } catch (IOException ignored) { }
    }

    // ------------------------------------------------------------------ protocol
    private static void writeCommand(OutputStream out, Object... args) throws IOException {
        ByteArrayOutputStream b = new ByteArrayOutputStream(64);
        b.write(('*' + Integer.toString(args.length) + "\r\n").getBytes(StandardCharsets.US_ASCII));
        for (Object a : args) {
            byte[] bytes = a instanceof byte[] ? (byte[]) a : String.valueOf(a).getBytes(StandardCharsets.UTF_8);
            b.write(('$' + Integer.toString(bytes.length) + "\r\n").getBytes(StandardCharsets.US_ASCII));
            b.write(bytes);
            b.write('\r'); b.write('\n');
        }
        out.write(b.toByteArray());
    }

    private static String readLine(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder();
        int c;
        while ((c = in.read()) >= 0) {
            if (c == '\r') { in.read(); return sb.toString(); }
            sb.append((char) c);
        }
        throw new EOFException();
    }

    /** Error replies are RETURNED (as RedisException objects) so pipelines can read every reply and keep the connection in sync. */
    private static Object readReply(InputStream in) throws IOException {
        int t = in.read();
        if (t < 0) throw new EOFException();
        switch (t) {
            case '+': return readLine(in);
            case '-': return new RedisException(readLine(in));
            case ':': return Long.parseLong(readLine(in));
            case '$': {
                int len = Integer.parseInt(readLine(in));
                if (len < 0) return null;
                byte[] b = in.readNBytes(len);
                if (b.length < len) throw new EOFException();
                in.read(); in.read();
                return b;
            }
            case '*': {
                int n = Integer.parseInt(readLine(in));
                if (n < 0) return null;
                List<Object> l = new ArrayList<>(n);
                for (int i = 0; i < n; i++) l.add(readReply(in));
                return l;
            }
            default: throw new IOException("bad RESP type byte " + t);
        }
    }

    // ------------------------------------------------------------------ public API
    public Object call(Object... args) throws IOException { return callWithTimeout(soTimeoutMs, args); }

    /** For blocking commands (XREADGROUP ... BLOCK) the socket read timeout must exceed the block time. */
    public Object callWithTimeout(int timeoutMs, Object... args) throws IOException {
        Conn c = borrow();
        Object reply;
        try {
            c.socket.setSoTimeout(timeoutMs);
            writeCommand(c.out, args);
            c.out.flush();
            reply = readReply(c.in);
        } catch (IOException e) {
            discard(c);                       // protocol state unknown after an I/O error or timeout
            throw e;
        }
        release(c);
        if (reply instanceof RedisException) throw (RedisException) reply;
        return reply;
    }

    /** Sends all commands on ONE connection and returns one reply per command (needed for MULTI/EXEC). */
    public List<Object> pipeline(List<Object[]> commands) throws IOException {
        Conn c = borrow();
        List<Object> replies = new ArrayList<>(commands.size());
        try {
            c.socket.setSoTimeout(soTimeoutMs);
            for (Object[] cmd : commands) writeCommand(c.out, cmd);
            c.out.flush();
            for (int i = 0; i < commands.size(); i++) replies.add(readReply(c.in));
        } catch (IOException e) {
            discard(c);
            throw e;
        }
        release(c);
        return replies;
    }

    public static String str(Object o) { return o == null ? null : (o instanceof byte[] ? new String((byte[]) o, StandardCharsets.UTF_8) : o.toString()); }

    public String get(String key) throws IOException { return str(call("GET", key)); }
    public void setPx(String key, String value, long ttlMillis) throws IOException { call("SET", key, value, "PX", ttlMillis); }
    /** SET key value NX EX ttl: true if this caller created the key (the idempotency gate). */
    public boolean setNxEx(String key, String value, long ttlSeconds) throws IOException { return call("SET", key, value, "NX", "EX", ttlSeconds) != null; }
    public long del(String... keys) throws IOException {
        Object[] a = new Object[keys.length + 1];
        a[0] = "DEL"; System.arraycopy(keys, 0, a, 1, keys.length);
        return (Long) call(a);
    }
    public boolean ping() { try { return "PONG".equals(call("PING")); } catch (IOException e) { return false; } }

    @Override
    public void close() {
        closed = true;
        Conn c;
        while ((c = idle.poll()) != null) discard(c);
    }
}
