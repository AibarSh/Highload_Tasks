package sis4;

public final class Main {
    public static void main(String[] args) throws Exception {
        Config cfg = Config.fromEnv();
        App app = new App(cfg);
        Thread hook = new Thread(() -> {
            System.out.println("SIGTERM: draining");
            app.drainAndClose(cfg.lng("DRAIN_MS", 5000), cfg.lng("GRACE_MS", 25000));
        }, "shutdown");
        Runtime.getRuntime().addShutdownHook(hook);
        Thread.currentThread().join();
    }
}
