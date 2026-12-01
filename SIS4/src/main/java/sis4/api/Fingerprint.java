package sis4.api;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.TreeMap;
import notification.v1.SubmitEventRequest;

/** SHA-256 of the semantic content of a request (not of its bytes: map order in protobuf is not canonical). */
final class Fingerprint {
    private Fingerprint() {}

    static String of(SubmitEventRequest r) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            put(md, r.getRecipientId());
            put(md, Integer.toString(r.getChannelValue()));
            put(md, r.getTemplateId());
            for (var e : new TreeMap<>(r.getDataMap()).entrySet()) { put(md, e.getKey()); put(md, e.getValue()); }
            StringBuilder sb = new StringBuilder();
            for (byte b : md.digest()) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void put(MessageDigest md, String s) {          // length prefix: ("ab","c") differs from ("a","bc")
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        md.update((byte) (b.length >>> 24)); md.update((byte) (b.length >>> 16)); md.update((byte) (b.length >>> 8)); md.update((byte) b.length);
        md.update(b);
    }
}
