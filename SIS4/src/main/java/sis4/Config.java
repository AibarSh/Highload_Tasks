package sis4;

import java.util.Map;

/** All settings come from environment variables (12-factor), so the same image runs locally, in compose and in Kubernetes. */
public final class Config {
    private final Map<String, String> env;

    public Config(Map<String, String> env) { this.env = env; }

    public static Config fromEnv() { return new Config(System.getenv()); }

    public String str(String key, String def) {
        String v = env.get(key);
        return v == null || v.isBlank() ? def : v.trim();
    }
    public int integer(String key, int def) { return Integer.parseInt(str(key, Integer.toString(def))); }
    public long lng(String key, long def) { return Long.parseLong(str(key, Long.toString(def))); }
    public double dbl(String key, double def) { return Double.parseDouble(str(key, Double.toString(def))); }
    public boolean bool(String key, boolean def) { return Boolean.parseBoolean(str(key, Boolean.toString(def))); }
}
