package dev.xd1137.playerkernel.viaproxy;

import dev.xd1137.playerkernel.packet.PacketDirection;
import dev.xd1137.playerkernel.packet.PacketEnvelope;
import dev.xd1137.playerkernel.packet.PacketEventDispatcher;
import dev.xd1137.playerkernel.packet.ProtocolState;
import dev.xd1137.playerkernel.session.BackendEndpoint;
import dev.xd1137.playerkernel.session.BackendSession;
import dev.xd1137.playerkernel.session.BackendSessionRuntime;
import io.netty.channel.Channel;
import net.raphimc.netminecraft.constants.IntendedState;
import net.raphimc.netminecraft.packet.Packet;
import net.raphimc.netminecraft.packet.impl.handshaking.C2SHandshakingClientIntentionPacket;
import net.raphimc.netminecraft.packet.impl.status.C2SStatusPingRequestPacket;
import net.raphimc.netminecraft.packet.impl.status.C2SStatusRequestPacket;
import net.raphimc.netminecraft.packet.impl.status.S2CStatusPongResponsePacket;
import net.raphimc.netminecraft.packet.impl.status.S2CStatusResponsePacket;
import net.raphimc.viaproxy.ViaProxy;
import net.raphimc.viaproxy.plugins.ViaProxyPlugin;
import net.raphimc.viaproxy.plugins.events.ClientLoggedInEvent;
import net.raphimc.viaproxy.proxy.session.ProxyConnection;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Small integration harness: after a client login, open a second independent
 * backend connection and complete a STATUS request/ping without touching the
 * primary connection's channel attribute or packet registry.
 */
public final class PlayerKernelViaProxyPlugin extends ViaProxyPlugin {
    private final Map<UUID, BackendSessionRuntime<Packet>> activeSessions = new ConcurrentHashMap<>();

    @Override
    public void onEnable() {
        System.out.println("[PlayerKernel] ViaProxy adapter loaded; waiting for client login.");
        ViaProxy.EVENT_MANAGER.register(
                (Consumer<ClientLoggedInEvent>) event -> this.startStatusProbe(event.getProxyConnection()),
                ClientLoggedInEvent.class
        );
    }

    @Override
    public void onDisable() {
        this.activeSessions.values().forEach(BackendSessionRuntime::closeAsync);
        this.activeSessions.clear();
    }

    private void startStatusProbe(final ProxyConnection primary) {
        final Channel primaryBackend = primary.getChannel();
        final Channel clientChannel = primary.getC2P();
        final SocketAddress remote = primaryBackend == null ? null : primaryBackend.remoteAddress();
        if (!(remote instanceof InetSocketAddress address)
                || clientChannel == null
                || primary.getClientVersion() == null
                || primary.getServerVersion() == null) {
            System.out.println("[PlayerKernel] Secondary probe skipped: primary connection metadata unavailable.");
            return;
        }

        final BackendEndpoint endpoint = new BackendEndpoint(address.getHostString(), address.getPort());
        final BackendSession session = new BackendSession(endpoint);
        final ViaProxyBackendTransport transport = new ViaProxyBackendTransport(primary, session.id());
        final BackendSessionRuntime<Packet> runtime = new BackendSessionRuntime<>(session, transport);
        this.activeSessions.put(session.id(), runtime);

        final AtomicBoolean pingSent = new AtomicBoolean();
        final AtomicLong pingStartedAt = new AtomicLong();
        final AtomicBoolean finished = new AtomicBoolean();
        final AtomicReference<PacketEventDispatcherSubscription> subscriptionRef = new AtomicReference<>();
        final PacketEventDispatcherSubscription subscription = new PacketEventDispatcherSubscription(
                runtime.packetEvents().subscribe(envelope -> {
                    final Packet packet = envelope.decodedPacket().orElse(null);
                    if (packet instanceof S2CStatusResponsePacket response) {
                        System.out.println("[PlayerKernel] SECOND STATUS RESPONSE: " + response.statusJson);
                        if (pingSent.compareAndSet(false, true)) {
                            final long now = System.currentTimeMillis();
                            pingStartedAt.set(now);
                            final PacketEnvelope<Packet> ping = transport.envelope(
                                    PacketDirection.SERVERBOUND,
                                    new C2SStatusPingRequestPacket(now)
                            );
                            runtime.send(ping).whenComplete((ignored, error) -> {
                                if (error != null) {
                                    this.finishProbe(session.id(), runtime, subscriptionRef.get(), finished, error);
                                }
                            });
                        }
                    } else if (packet instanceof S2CStatusPongResponsePacket pong) {
                        final long elapsed = Math.max(0L, System.currentTimeMillis() - pingStartedAt.get());
                        System.out.println("[PlayerKernel] SECOND STATUS PONG: payload="
                                + pong.startTime + ", elapsed=" + elapsed + "ms");
                        this.finishProbe(session.id(), runtime, subscriptionRef.get(), finished, null);
                    }
                })
        );
        subscriptionRef.set(subscription);

        runtime.connect().whenComplete((ignored, connectError) -> {
            if (connectError != null) {
                this.finishProbe(session.id(), runtime, subscription, finished, connectError);
                return;
            }

            final ProxyConnection secondary = transport.secondaryConnection();
            final Channel secondaryChannel = secondary == null ? null : secondary.getChannel();
            if (secondaryChannel == null || !secondaryChannel.isActive()) {
                this.finishProbe(session.id(), runtime, subscription, finished,
                        new IllegalStateException("secondary channel became inactive after connect"));
                return;
            }

            secondaryChannel.eventLoop().schedule(() -> {
                if (session.lifecycleState() == dev.xd1137.playerkernel.session.SessionLifecycleState.CONNECTED) {
                    this.finishProbe(session.id(), runtime, subscription, finished,
                            new java.util.concurrent.TimeoutException("secondary STATUS probe timed out"));
                }
            }, 15, TimeUnit.SECONDS);

            String handshakeHost = address.getHostString();
            int handshakePort = address.getPort();
            if (!ViaProxy.getConfig().getProxy().shouldRewriteHandshakePacket()
                    && primary.getClientHandshakeAddress() != null) {
                handshakeHost = primary.getClientHandshakeAddress().getHost();
                handshakePort = primary.getClientHandshakeAddress().getPort();
            }

            final C2SHandshakingClientIntentionPacket handshake =
                    new C2SHandshakingClientIntentionPacket(
                            primary.getClientVersion().getOriginalVersion(),
                            handshakeHost,
                            handshakePort,
                            IntendedState.STATUS
                    );

            runtime.send(transport.envelope(PacketDirection.SERVERBOUND, handshake))
                    .thenCompose(nothing -> {
                        session.advanceProtocolState(ProtocolState.STATUS);
                        return runtime.send(transport.envelope(
                                PacketDirection.SERVERBOUND, new C2SStatusRequestPacket()
                        ));
                    })
                    .whenComplete((nothing, error) -> {
                        if (error != null) {
                            this.finishProbe(session.id(), runtime, subscription, finished, error);
                        } else {
                            System.out.println("[PlayerKernel] Independent STATUS request sent; primarySessionUnchanged="
                                    + (ProxyConnection.fromChannel(clientChannel) == primary));
                        }
                    });
        });
    }

    private void finishProbe(
            final UUID sessionId,
            final BackendSessionRuntime<Packet> runtime,
            final PacketEventDispatcherSubscription subscription,
            final AtomicBoolean finished,
            final Throwable error
    ) {
        if (!finished.compareAndSet(false, true)) {
            return;
        }
        if (error != null) {
            System.out.println("[PlayerKernel] Secondary STATUS probe failed: " + error);
        }
        subscription.close();
        runtime.closeAsync().whenComplete((ignored, closeError) -> {
            this.activeSessions.remove(sessionId, runtime);
            if (closeError != null) {
                System.out.println("[PlayerKernel] Secondary STATUS probe close failed: " + closeError);
            } else if (error == null) {
                System.out.println("[PlayerKernel] Independent STATUS round-trip completed; session closed.");
            }
        });
    }

    private record PacketEventDispatcherSubscription(
            dev.xd1137.playerkernel.packet.PacketEventDispatcher.Subscription delegate
    ) implements AutoCloseable {
        @Override
        public void close() {
            this.delegate.close();
        }
    }
}
