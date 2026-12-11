package redisclone;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Minimal concurrent load generator for the Redis-compatible TCP server.
 *
 * Usage:
 *   java -cp out redisclone.Benchmark [port] [clients] [totalRequests]
 *       [pipeline] [valueBytes] --flushall
 *
 * Runs SET and GET workloads using matching deterministic keys.
 * Performs a discarded warm-up before the measured workload and reports
 * throughput plus pipeline batch round-trip latency percentiles.
 *
 * WARNING: This benchmark sends FLUSHALL to the target server.
 * Use only with a disposable server and explicitly pass --flushall.
 */
public final class Benchmark {

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 6379;
        int clients = args.length > 1 ? Integer.parseInt(args[1]) : 50;
        int total = args.length > 2 ? Integer.parseInt(args[2]) : 100_000;
        int pipeline = args.length > 3 ? Integer.parseInt(args[3]) : 1;
        int valueBytes = args.length > 4 ? Integer.parseInt(args[4]) : 16;
        boolean allowFlushAll = args.length > 5
            && args[5].equalsIgnoreCase("--flushall");

        if (!allowFlushAll) {
            throw new IllegalArgumentException(
                    "This benchmark uses FLUSHALL. Run against a disposable test server "
                            + "and pass --flushall explicitly.");
        }
        if (clients <= 0 || total <= 0 || pipeline <= 0 || valueBytes <= 0
                || total % clients != 0 || (total / clients) % pipeline != 0) {
            throw new IllegalArgumentException(
                    "Require positive values, total divisible by clients, and per-client requests divisible by pipeline");
        }

        String value = "x".repeat(valueBytes);
        System.out.printf("clients=%d total=%d pipeline=%d value=%dB%n",
                clients, total, pipeline, valueBytes);

        int warmupTotal = Math.min(total,
                Math.max(clients * pipeline, total / 10));
        warmupTotal -= warmupTotal % (clients * pipeline);

        if (warmupTotal > 0) {
            flushDatabase(port);
            System.out.println("Warm-up (results discarded)...");
            run("SET", port, clients, warmupTotal, pipeline, value);
            run("GET", port, clients, warmupTotal, pipeline, value);
        }

        flushDatabase(port);
        System.out.println("Measured benchmark:");

        run("SET", port, clients, total, pipeline, value);
        run("GET", port, clients, total, pipeline, value);
    }


    private static void run(String op, int port, int clients, int total,
                            int pipeline, String value) throws Exception {
        int perClient = total / clients;
        int batches = perClient / pipeline;

        long[][] latencies = new long[clients][batches];
        CountDownLatch ready = new CountDownLatch(clients);
        CountDownLatch go = new CountDownLatch(1);
        Thread[] threads = new Thread[clients];
        AtomicReference<Throwable> failure = new AtomicReference<>();

        for (int c = 0; c < clients; c++) {
            final int id = c;

            threads[c] = new Thread(() -> {
                try (Socket socket = new Socket("127.0.0.1", port)) {
                    socket.setTcpNoDelay(true);
                    OutputStream out = socket.getOutputStream();
                    InputStream in = new BufferedInputStream(socket.getInputStream());

                    ready.countDown();
                    go.await();

                    for (int b = 0; b < batches; b++) {
                        StringBuilder request = new StringBuilder();

                        for (int i = 0; i < pipeline; i++) {
                            int sequence = b * pipeline + i;
                            String key = "bench:" + id + ":" + sequence;

                            request.append(op.equals("SET")
                                    ? command("SET", key, value)
                                    : command("GET", key));
                        }

                        long start = System.nanoTime();
                        out.write(request.toString().getBytes(StandardCharsets.UTF_8));
                        out.flush();

                        for (int i = 0; i < pipeline; i++) {
                           verifyReply(in, op, value);
                        }

                        latencies[id][b] = System.nanoTime() - start;
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                    ready.countDown();
                }
            }, "benchmark-client-" + c);

            threads[c].start();
        }

        ready.await();
        long begin = System.nanoTime();
        go.countDown();

        for (Thread thread : threads) {
            thread.join();
        }

        double seconds = (System.nanoTime() - begin) / 1e9;

        if (failure.get() != null) {
            throw new RuntimeException("Benchmark client failed", failure.get());
        }

        long[] all = Arrays.stream(latencies)
                .flatMapToLong(Arrays::stream)
                .sorted()
                .toArray();

        long requests = (long) clients * batches * pipeline;

        System.out.printf(
                "%s: %d requests in %.2fs -> %.0f req/s | pipeline round-trip p50=%.2fms p99=%.2fms max=%.2fms%n",
                op, requests, seconds, requests / seconds,
                all[all.length / 2] / 1e6,
                all[(int) (all.length * 0.99)] / 1e6,
                all[all.length - 1] / 1e6);
    }

    private static void flushDatabase(int port) throws IOException {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            OutputStream out = socket.getOutputStream();
            InputStream in = new BufferedInputStream(socket.getInputStream());

            out.write(command("FLUSHALL").getBytes(StandardCharsets.UTF_8));
            out.flush();

            int type = in.read();
            String reply = readLine(in);

            if (type != '+' || !reply.equals("OK")) {
                throw new IOException("FLUSHALL failed: " + (char) type + reply);
            }
        }
    }
    private static String command(String... parts) {
        StringBuilder builder = new StringBuilder("*")
                .append(parts.length).append("\r\n");

        for (String part : parts) {
            builder.append('$')
                    .append(part.getBytes(StandardCharsets.UTF_8).length)
                    .append("\r\n")
                    .append(part)
                    .append("\r\n");
        }

        return builder.toString();
    }

    private static void verifyReply(InputStream in, String op, String expected)
        throws IOException {

        int type = in.read();

        if (type == -1) {
            throw new IOException("Server closed connection");
        }

        String line = readLine(in);

        if (op.equals("SET")) {
            if (type != '+' || !line.equals("OK")) {
                throw new IOException("Unexpected SET response: " + (char) type + line);
            }
            return;
        }

        if (type != '$') {
            throw new IOException("Unexpected GET response type: " + (char) type);
        }

        int length = Integer.parseInt(line);
        byte[] expectedBytes = expected.getBytes(StandardCharsets.UTF_8);

        if (length != expectedBytes.length) {
            throw new IOException("GET returned unexpected value length: " + length);
        }

        byte[] data = in.readNBytes(length + 2);

        if (data.length != length + 2
                || !Arrays.equals(expectedBytes,
                        Arrays.copyOf(data, length))
                || data[length] != '\r'
                || data[length + 1] != '\n') {
            throw new IOException("GET returned incorrect value");
        }
    }

    private static String readLine(InputStream in) throws IOException {
        StringBuilder builder = new StringBuilder();
        int b;

        while ((b = in.read()) != '\r') {
            if (b == -1) {
                throw new IOException("Unexpected EOF");
            }

            builder.append((char) b);
        }

        if (in.read() != '\n') {
            throw new IOException("Malformed RESP line");
        }

        return builder.toString();
    }
}
