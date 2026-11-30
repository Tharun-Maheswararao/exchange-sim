package exsim.mdsvc;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * One feed subscriber: a queue of frames drained by its own writer thread, so a slow
 * reader can never slow the book keeper. Live frames are capped at {@code capacity};
 * a snapshot may exceed the cap once (it is the size of the book), so memory per
 * subscriber stays bounded by book size plus the cap.
 */
final class Subscriber {
    private final Socket socket;
    private final LinkedBlockingQueue<byte[]> queue = new LinkedBlockingQueue<>();
    private final int capacity;
    private volatile boolean dead;
    long lastOverflowNanos;
    final String name;

    Subscriber(Socket socket, int capacity) {
        this.socket = socket;
        this.capacity = capacity;
        this.name = String.valueOf(socket.getRemoteSocketAddress());
        Thread writer = new Thread(this::drain, "feed-" + name);
        writer.setDaemon(true);
        writer.start();
    }

    /** False if the live-frame cap is reached. */
    boolean offer(byte[] frame) {
        return queue.size() < capacity && queue.offer(frame);
    }

    /** Replaces everything queued with a fresh snapshot (join or conflation). */
    void conflate(List<byte[]> snapshot) {
        queue.clear();
        queue.addAll(snapshot);
    }

    boolean dead() {
        return dead;
    }

    void close() {
        dead = true;
        try {
            socket.close();
        } catch (IOException ignored) {
            // closing anyway
        }
    }

    private void drain() {
        try (OutputStream out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16)) {
            while (!dead) {
                byte[] f = queue.take();
                out.write(f);
                byte[] next;
                while ((next = queue.poll()) != null) {
                    out.write(next);
                }
                out.flush();
            }
        } catch (IOException e) {
            dead = true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            dead = true;
        }
    }
}
