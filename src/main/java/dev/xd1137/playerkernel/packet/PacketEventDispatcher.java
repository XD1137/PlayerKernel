package dev.xd1137.playerkernel.packet;

import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * Synchronous, thread-safe listener registry for packets belonging to one session.
 *
 * Dispatch runs on the calling thread. A transport adapter should call publish from
 * the owning channel's event loop when listener ordering must follow packet I/O.
 */
public final class PacketEventDispatcher<P> {
    private final CopyOnWriteArrayList<Consumer<PacketEnvelope<P>>> listeners =
            new CopyOnWriteArrayList<>();

    public Subscription subscribe(final Consumer<PacketEnvelope<P>> listener) {
        Objects.requireNonNull(listener, "listener");
        this.listeners.add(listener);
        return new Subscription(() -> this.listeners.remove(listener));
    }

    public void publish(final PacketEnvelope<P> packet) {
        Objects.requireNonNull(packet, "packet");
        for (Consumer<PacketEnvelope<P>> listener : this.listeners) {
            listener.accept(packet);
        }
    }

    public int listenerCount() {
        return this.listeners.size();
    }

    public static final class Subscription implements AutoCloseable {
        private final Runnable unsubscribe;
        private boolean closed;

        private Subscription(final Runnable unsubscribe) {
            this.unsubscribe = unsubscribe;
        }

        @Override
        public synchronized void close() {
            if (!this.closed) {
                this.closed = true;
                this.unsubscribe.run();
            }
        }

        public synchronized boolean isClosed() {
            return this.closed;
        }
    }
}
