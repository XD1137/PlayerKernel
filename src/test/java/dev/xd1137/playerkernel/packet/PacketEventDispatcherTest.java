package dev.xd1137.playerkernel.packet;

import org.junit.jupiter.api.Test;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class PacketEventDispatcherTest {
    @Test
    void publishesToSubscribersAndStopsAfterSubscriptionClose() {
        final PacketEventDispatcher<String> dispatcher = new PacketEventDispatcher<>();
        final AtomicInteger calls = new AtomicInteger();
        final PacketEventDispatcher.Subscription subscription =
                dispatcher.subscribe(packet -> calls.incrementAndGet());
        final PacketEnvelope<String> packet = new PacketEnvelope<>(
                UUID.randomUUID(), PacketDirection.SERVERBOUND, ProtocolState.PLAY,
                777, 0x04, "C2S_TEST", "decoded", new byte[]{7}
        );

        dispatcher.publish(packet);
        subscription.close();
        subscription.close();
        dispatcher.publish(packet);

        assertEquals(1, calls.get());
        assertEquals(0, dispatcher.listenerCount());
        assertTrue(subscription.isClosed());
    }
}
