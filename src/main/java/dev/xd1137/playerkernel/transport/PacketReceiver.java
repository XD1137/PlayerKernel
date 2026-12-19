package dev.xd1137.playerkernel.transport;

import dev.xd1137.playerkernel.packet.PacketEnvelope;

/** Receives packets arriving from one backend connection. */
@FunctionalInterface
public interface PacketReceiver<P> {
    void receive(PacketEnvelope<P> packet);
}
