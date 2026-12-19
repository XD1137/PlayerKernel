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
    private final CopyOnWriteArrayList<Registration<P>> listeners = new CopyOnWriteArrayList<>();

    public Subscription subscribe(final Consumer<PacketEnvelope<P>> listener) {
        final Registration<P> registration = new Registration<>(Objects.requireNonNull(listener, "listener"));
        this.listeners.add(registration);
        return new Subscription(() -> this.listeners.remove(registration));
    }

    public void publish(final PacketEnvelope<P> packet) {
        Objects.requireNonNull(packet, "packet");
        for (Registration<P> registration : this.listeners) {
            registration.listener().accept(packet);
        }
    }

    public int listenerCount() {
        return this.listeners.size();
    }

    private record Registration<P>(Consumer<PacketEnvelope<P>> listener) {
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
