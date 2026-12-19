package dev.xd1137.playerkernel.viaproxy;

import com.mojang.authlib.GameProfile;
import dev.xd1137.playerkernel.packet.PacketDirection;
import dev.xd1137.playerkernel.packet.PacketEnvelope;
import dev.xd1137.playerkernel.packet.ProtocolState;
import dev.xd1137.playerkernel.session.BackendEndpoint;
import dev.xd1137.playerkernel.session.BackendSession;
import dev.xd1137.playerkernel.session.BackendSessionHandle;
import dev.xd1137.playerkernel.session.BackendSessionRegistry;
import dev.xd1137.playerkernel.session.BackendSessionRuntime;
import dev.xd1137.playerkernel.session.SessionLifecycleState;
import io.netty.channel.Channel;
import net.raphimc.netminecraft.constants.IntendedState;
import net.raphimc.netminecraft.packet.Packet;
import net.raphimc.netminecraft.packet.UnknownPacket;
import net.raphimc.netminecraft.packet.impl.configuration.C2SConfigCookieResponsePacket;
import net.raphimc.netminecraft.packet.impl.configuration.C2SConfigFinishConfigurationPacket;
import net.raphimc.netminecraft.packet.impl.configuration.C2SConfigKeepAlivePacket;
import net.raphimc.netminecraft.packet.impl.configuration.C2SConfigSelectKnownPacksPacket;
import net.raphimc.netminecraft.packet.impl.configuration.S2CConfigCookieRequestPacket;
import net.raphimc.netminecraft.packet.impl.configuration.S2CConfigDisconnectPacket;
import net.raphimc.netminecraft.packet.impl.configuration.S2CConfigFinishConfigurationPacket;
import net.raphimc.netminecraft.packet.impl.configuration.S2CConfigKeepAlivePacket;
import net.raphimc.netminecraft.packet.impl.configuration.S2CConfigSelectKnownPacksPacket;
import net.raphimc.netminecraft.packet.impl.handshaking.C2SHandshakingClientIntentionPacket;
import net.raphimc.netminecraft.packet.impl.login.C2SLoginAcknowledgedPacket;
import net.raphimc.netminecraft.packet.impl.login.C2SLoginHelloPacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginCompressionPacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginDisconnectPacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginGameProfilePacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginHelloPacket;
import net.raphimc.netminecraft.packet.impl.play.C2SPlayKeepAlivePacket;
import net.raphimc.netminecraft.packet.impl.play.S2CPlayKeepAlivePacket;
import net.raphimc.viaproxy.ViaProxy;
import net.raphimc.viaproxy.plugins.ViaProxyPlugin;
import net.raphimc.viaproxy.plugins.events.ClientLoggedInEvent;
import net.raphimc.viaproxy.proxy.session.ProxyConnection;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * Integration harness for a persistent, independent offline-mode backend session.
 * The session is owned by PlayerKernel's runtime and never forwards through the
 * primary client connection.
 */
public final class PlayerKernelViaProxyPlugin extends ViaProxyPlugin {
    private static final BackendSessionRegistry<Packet> SESSION_REGISTRY = new BackendSessionRegistry<>();
    private final Map<UUID, ActiveSession> activeSessions = new ConcurrentHashMap<>();

    /** Public application API for discovering and controlling active ViaProxy backend sessions. */
    public static BackendSessionRegistry<Packet> sessions() {
        return SESSION_REGISTRY;
    }

    @Override
    public void onEnable() {
        System.out.println("[PlayerKernel] ViaProxy adapter loaded; waiting for client login.");
        ViaProxy.EVENT_MANAGER.register(
                (Consumer<ClientLoggedInEvent>) event -> this.startOfflineLoginSession(event.getProxyConnection()),
                ClientLoggedInEvent.class
        );
    }

    @Override
    public void onDisable() {
        this.activeSessions.values().forEach(handle -> this.closeSession(handle, null));
        this.activeSessions.clear();
    }

    private void startOfflineLoginSession(final ProxyConnection primary) {
        final Channel primaryBackend = primary.getChannel();
        final Channel clientChannel = primary.getC2P();
        final SocketAddress remote = primaryBackend == null ? null : primaryBackend.remoteAddress();
        if (!(remote instanceof InetSocketAddress address)
                || clientChannel == null
                || primary.getClientVersion() == null
                || primary.getServerVersion() == null
                || !clientChannel.isActive()) {
            System.out.println("[PlayerKernel] Secondary LOGIN skipped: primary connection metadata unavailable.");
            return;
        }

        final String playerName = "PKProbe"
                + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        final UUID offlineUuid = UUID.nameUUIDFromBytes(
                ("OfflinePlayer:" + playerName).getBytes(StandardCharsets.UTF_8)
        );
        final C2SLoginHelloPacket loginHello = new C2SLoginHelloPacket(playerName);
        loginHello.uuid = offlineUuid;
        final GameProfile loginProfile = new GameProfile(offlineUuid, playerName);

        final BackendEndpoint endpoint = new BackendEndpoint(address.getHostString(), address.getPort());
        final BackendSession session = new BackendSession(endpoint);
        final ViaProxyBackendTransport transport = new ViaProxyBackendTransport(
                primary, session.id(), loginProfile, loginHello
        );
        final BackendSessionRuntime<Packet> runtime = new BackendSessionRuntime<>(session, transport);
        final BackendSessionHandle<Packet> publicHandle = runtime.handle();
        final ActiveSession handle = new ActiveSession(session, transport, runtime, publicHandle, primary);
        this.activeSessions.put(session.id(), handle);
        SESSION_REGISTRY.register(publicHandle);

        handle.subscription = runtime.packetEvents().subscribe(envelope -> this.handleInbound(handle, envelope));

        runtime.connect().whenComplete((ignored, connectError) -> {
            if (connectError != null) {
                this.closeSession(handle, connectError);
                return;
            }

            final Channel secondaryChannel = transport.secondaryChannel();
            if (secondaryChannel == null || !secondaryChannel.isActive()) {
                this.closeSession(handle,
                        new IllegalStateException("secondary backend channel became inactive after connect"));
                return;
            }

            secondaryChannel.closeFuture().addListener(future -> {
                final SessionLifecycleState state = session.lifecycleState();
                if (state == SessionLifecycleState.CONNECTED) {
                    this.closeSession(handle,
                            new IllegalStateException("secondary backend closed unexpectedly"));
                } else {
                    this.closeSession(handle, null);
                }
            });

            secondaryChannel.eventLoop().schedule(() -> {
                if (session.lifecycleState() == SessionLifecycleState.CONNECTED
                        && session.protocolState() != ProtocolState.PLAY) {
                    this.closeSession(handle,
                            new java.util.concurrent.TimeoutException(
                                    "secondary LOGIN/CONFIGURATION did not reach PLAY within 30 seconds"
                            ));
                }
            }, 30, TimeUnit.SECONDS);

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
                            IntendedState.LOGIN
                    );

            runtime.send(transport.envelope(PacketDirection.SERVERBOUND, handshake))
                    .thenRun(() -> session.advanceProtocolState(ProtocolState.LOGIN))
                    .thenCompose(ignoredSend -> runtime.send(
                            transport.envelope(PacketDirection.SERVERBOUND, loginHello)
                    ))
                    .whenComplete((nothing, sendError) -> {
                        if (sendError != null) {
                            this.closeSession(handle, sendError);
                        } else {
                            System.out.println("[PlayerKernel] Independent LOGIN identity sent: name="
                                    + playerName + ", uuid=" + offlineUuid
                                    + ", primarySessionUnchanged="
                                    + (ProxyConnection.fromChannel(clientChannel) == primary));
                        }
                    });
        });
    }

    private void handleInbound(
            final ActiveSession handle,
            final PacketEnvelope<Packet> envelope
    ) {
        final Packet packet = envelope.decodedPacket().orElse(null);
        if (packet == null) {
            return;
        }

        if (packet instanceof S2CLoginCompressionPacket compression) {
            final Channel channel = handle.transport.secondaryChannel();
            if (channel != null) {
                channel.attr(net.raphimc.netminecraft.constants.MCPipeline.COMPRESSION_THRESHOLD_ATTRIBUTE_KEY)
                        .set(compression.compressionThreshold);
                System.out.println("[PlayerKernel] SECOND LOGIN compression threshold="
                        + compression.compressionThreshold);
            }
            return;
        }

        if (packet instanceof S2CLoginHelloPacket encryptionRequest) {
            System.out.println("[PlayerKernel] SECOND LOGIN requires online authentication; "
                    + "offline-mode session cannot answer encryption request (serverId="
                    + encryptionRequest.serverId + ").");
            this.closeSession(handle, null);
            return;
        }

        if (packet instanceof S2CLoginDisconnectPacket disconnect) {
            System.out.println("[PlayerKernel] SECOND LOGIN rejected: " + disconnect.reason);
            this.closeSession(handle, null);
            return;
        }

        if (packet instanceof S2CLoginGameProfilePacket success) {
            System.out.println("[PlayerKernel] SECOND LOGIN SUCCESS: server accepted "
                    + success.name + " uuid=" + success.uuid);
            if (envelope.protocolVersion() < 764) {
                try {
                    handle.transport.advanceLegacyLoginToPlay();
                    handle.session.advanceProtocolState(ProtocolState.PLAY);
                    System.out.println("[PlayerKernel] Legacy protocol "
                            + envelope.protocolVersion()
                            + " has no Login Acknowledged or CONFIGURATION phase; entering PLAY directly.");
                } catch (final Throwable stateError) {
                    this.closeSession(handle, stateError);
                }
            } else {
                this.send(handle, new C2SLoginAcknowledgedPacket(), () -> {
                    handle.session.advanceProtocolState(ProtocolState.CONFIGURATION);
                    System.out.println("[PlayerKernel] SECOND LOGIN ACK sent; entering CONFIGURATION.");
                });
            }
            return;
        }

        if (packet instanceof S2CConfigSelectKnownPacksPacket knownPacks) {
            System.out.println("[PlayerKernel] SECOND CONFIG known packs received; responding with empty selection.");
            this.send(handle, new C2SConfigSelectKnownPacksPacket(List.of()), null);
            return;
        }

        if (packet instanceof S2CConfigCookieRequestPacket cookieRequest) {
            this.send(handle, new C2SConfigCookieResponsePacket(cookieRequest.key, null), null);
            return;
        }

        if (packet instanceof S2CConfigKeepAlivePacket keepAlive) {
            this.send(handle, new C2SConfigKeepAlivePacket(keepAlive.id), null);
            return;
        }

        if (packet instanceof S2CConfigDisconnectPacket disconnect) {
            System.out.println("[PlayerKernel] SECOND CONFIGURATION rejected: " + disconnect.reason);
            this.closeSession(handle, null);
            return;
        }

        if (packet instanceof S2CConfigFinishConfigurationPacket) {
            this.send(handle, new C2SConfigFinishConfigurationPacket(), () -> {
                handle.session.advanceProtocolState(ProtocolState.PLAY);
                System.out.println("[PlayerKernel] SECOND CONFIGURATION finished; registry and session are now PLAY.");
            });
            return;
        }

        if (packet instanceof S2CPlayKeepAlivePacket keepAlive) {
            this.send(handle, new C2SPlayKeepAlivePacket(keepAlive.id), null);
        }

        if (packet instanceof S2CLoginPlayPacket login) {
            System.out.println("[PlayerKernel] SECOND PLAY LOGIN decoded: entityId=" + login.entityId()
                    + ", hardcore=" + login.hardcore()
                    + ", dimensions=" + login.dimensionNames()
                    + ", dimension=" + login.dimensionName()
                    + ", gameMode=" + login.gameMode()
                    + ", unreadBytes=" + login.unreadBytes());
        }

        final int index = handle.playAndOtherPacketCount.incrementAndGet();
        if (index <= 20) {
            final String type = envelope.packetType().orElse(packet.getClass().getSimpleName());
            System.out.println("[PlayerKernel] SECOND SESSION PACKET #" + index
                    + ": state=" + envelope.protocolState()
                    + ", type=" + type
                    + ", packetId=0x" + Integer.toHexString(envelope.packetId())
                    + ", decoded=" + !(packet instanceof UnknownPacket));
        }
    }

    private void send(
            final ActiveSession handle,
            final Packet packet,
            final Runnable afterSend
    ) {
        final PacketEnvelope<Packet> envelope;
        try {
            envelope = handle.transport.envelope(PacketDirection.SERVERBOUND, packet);
        } catch (final Throwable error) {
            this.closeSession(handle, error);
            return;
        }

        handle.runtime.send(envelope).whenComplete((ignored, error) -> {
            if (error != null) {
                this.closeSession(handle, error);
            } else if (afterSend != null
                    && handle.session.lifecycleState() == SessionLifecycleState.CONNECTED) {
                try {
                    afterSend.run();
                } catch (final Throwable stateError) {
                    this.closeSession(handle, stateError);
                }
            }
        });
    }

    private void closeSession(final ActiveSession handle, final Throwable cause) {
        if (!handle.terminating.compareAndSet(false, true)) {
            return;
        }
        if (cause != null) {
            System.out.println("[PlayerKernel] Secondary session ending: " + cause);
        }
        if (handle.subscription != null) {
            handle.subscription.close();
        }
        handle.runtime.closeAsync().whenComplete((ignored, closeError) -> {
            this.activeSessions.remove(handle.session.id(), handle);
            SESSION_REGISTRY.remove(handle.session.id(), handle.publicHandle);
            if (closeError != null) {
                System.out.println("[PlayerKernel] Secondary session cleanup failed: " + closeError);
            } else {
                System.out.println("[PlayerKernel] Secondary session closed; primary connection remains independent.");
            }
        });
    }

    private static final class ActiveSession {
        private final BackendSession session;
        private final ViaProxyBackendTransport transport;
        private final BackendSessionRuntime<Packet> runtime;
        private final BackendSessionHandle<Packet> publicHandle;
        @SuppressWarnings("unused")
        private final ProxyConnection primary;
        private final AtomicBoolean terminating = new AtomicBoolean();
        private final AtomicInteger playAndOtherPacketCount = new AtomicInteger();
        private dev.xd1137.playerkernel.packet.PacketEventDispatcher.Subscription subscription;

        private ActiveSession(
                final BackendSession session,
                final ViaProxyBackendTransport transport,
                final BackendSessionRuntime<Packet> runtime,
                final BackendSessionHandle<Packet> publicHandle,
                final ProxyConnection primary
        ) {
            this.session = session;
            this.transport = transport;
            this.runtime = runtime;
            this.publicHandle = publicHandle;
            this.primary = primary;
        }
    }
}
