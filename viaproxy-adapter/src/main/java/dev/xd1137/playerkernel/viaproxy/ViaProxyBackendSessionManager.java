package dev.xd1137.playerkernel.viaproxy;

import com.mojang.authlib.GameProfile;
import dev.xd1137.playerkernel.packet.PacketDirection;
import dev.xd1137.playerkernel.packet.PacketEnvelope;
import dev.xd1137.playerkernel.packet.PacketEventDispatcher;
import dev.xd1137.playerkernel.packet.ProtocolState;
import dev.xd1137.playerkernel.session.BackendEndpoint;
import dev.xd1137.playerkernel.session.BackendSession;
import dev.xd1137.playerkernel.session.BackendSessionHandle;
import dev.xd1137.playerkernel.session.BackendSessionRegistry;
import dev.xd1137.playerkernel.session.BackendSessionRuntime;
import dev.xd1137.playerkernel.session.SessionLifecycleState;
import io.netty.channel.Channel;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import net.raphimc.netminecraft.constants.ConnectionState;
import net.raphimc.netminecraft.constants.MCPipeline;
import net.raphimc.netminecraft.constants.IntendedState;
import net.raphimc.netminecraft.packet.Packet;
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
import net.raphimc.netminecraft.packet.impl.play.C2SPlayKeepAlivePacket;
import net.raphimc.netminecraft.packet.impl.play.S2CPlayKeepAlivePacket;
import net.raphimc.viaproxy.ViaProxy;
import net.raphimc.viaproxy.proxy.session.ProxyConnection;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Creates and owns independent ViaProxy backend sessions.
 *
 * Sessions use a separate offline-mode identity. Online-mode encryption is deliberately
 * not emulated: servers requesting encryption cause that secondary session to close.
 */
public final class ViaProxyBackendSessionManager {
    private final BackendSessionRegistry<Packet> registry;
    private final Map<UUID, ManagedSession> managed = new ConcurrentHashMap<>();

    public ViaProxyBackendSessionManager(final BackendSessionRegistry<Packet> registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    public BackendSessionRegistry<Packet> registry() {
        return this.registry;
    }

    /**
     * Creates an independent offline-mode session against the backend of the supplied
     * primary ViaProxy connection. The returned object is available immediately so
     * callers can subscribe and install routes before starting I/O with connect(); observe
     * {@link ViaProxyBackendSession#ready()} for completion of TCP connect and initial LOGIN hello.
     */
    public ViaProxyBackendSession createOfflineSession(
            final ProxyConnection primary,
            final String playerName
    ) {
        Objects.requireNonNull(primary, "primary");
        final Channel primaryBackend = primary.getChannel();
        final SocketAddress remote = primaryBackend == null ? null : primaryBackend.remoteAddress();
        if (!(remote instanceof InetSocketAddress address)) {
            throw new IllegalStateException("primary ViaProxy backend address is unavailable");
        }
        return this.createOfflineSession(
                primary,
                new BackendEndpoint(address.getHostString(), address.getPort()),
                playerName
        );
    }

    /** Creates a session against an explicitly selected backend endpoint. */
    public ViaProxyBackendSession createOfflineSession(
            final ProxyConnection primary,
            final BackendEndpoint endpoint,
            final String playerName
    ) {
        Objects.requireNonNull(primary, "primary");
        Objects.requireNonNull(endpoint, "endpoint");
        validatePlayerName(playerName);

        final Channel primaryBackend = primary.getChannel();
        final Channel clientChannel = primary.getC2P();
        if (clientChannel == null
                || primary.getClientVersion() == null
                || primary.getServerVersion() == null
                || !clientChannel.isActive()
                || primaryBackend == null
                || !primaryBackend.isActive()) {
            throw new IllegalStateException("primary ViaProxy connection metadata is unavailable or inactive");
        }

        final UUID offlineUuid = UUID.nameUUIDFromBytes(
                ("OfflinePlayer:" + playerName).getBytes(StandardCharsets.UTF_8)
        );
        final C2SLoginHelloPacket loginHello = new C2SLoginHelloPacket(playerName);
        loginHello.uuid = offlineUuid;
        final GameProfile loginProfile = new GameProfile(offlineUuid, playerName);

        final BackendSession session = new BackendSession(endpoint);
        final ViaProxyBackendTransport transport = new ViaProxyBackendTransport(
                primary, session.id(), loginProfile, loginHello
        );
        final BackendSessionRuntime<Packet> runtime = new BackendSessionRuntime<>(session, transport);
        final BackendSessionHandle<Packet> handle = runtime.handle();
        final CompletableFuture<Void> ready = new CompletableFuture<>();
        final ViaProxyBackendSession publicSession = new ViaProxyBackendSession(handle, transport, this, ready);
        final ManagedSession managedSession = new ManagedSession(session, transport, runtime, publicSession, primary, loginHello, ready);
        if (this.managed.putIfAbsent(session.id(), managedSession) != null) {
            throw new IllegalStateException("generated duplicate backend session ID");
        }
        this.registry.register(handle);
        managedSession.subscription = handle.subscribe(envelope -> this.handleInbound(managedSession, envelope));

        return publicSession;
    }

    /** Closes and unregisters one managed session. */
    public CompletionStage<Void> close(final UUID sessionId) {
        Objects.requireNonNull(sessionId, "sessionId");
        final ManagedSession managedSession = this.managed.get(sessionId);
        return managedSession == null
                ? CompletableFuture.completedFuture(null)
                : this.close(managedSession, null);
    }

    /** Starts the secondary connection once and sends its LOGIN handshake/hello. */
    public CompletionStage<Void> connect(final UUID sessionId) {
        Objects.requireNonNull(sessionId, "sessionId");
        final ManagedSession managedSession = this.managed.get(sessionId);
        if (managedSession == null || managedSession.terminating.get()) {
            return CompletableFuture.failedFuture(new IllegalStateException("backend session is not active"));
        }
        if (managedSession.connecting.compareAndSet(false, true)) {
            this.startConnect(managedSession);
        }
        return managedSession.ready;
    }

    private void startConnect(final ManagedSession managedSession) {
        final BackendSession session = managedSession.session;
        final ViaProxyBackendTransport transport = managedSession.transport;
        final BackendSessionRuntime<Packet> runtime = managedSession.runtime;
        final ProxyConnection primary = managedSession.primary;
        final BackendEndpoint endpoint = session.endpoint();
        final C2SLoginHelloPacket loginHello = managedSession.loginHello;
        runtime.connect().whenComplete((ignored, connectError) -> {
            if (connectError != null) {
                managedSession.ready.completeExceptionally(connectError);
                this.close(managedSession, connectError);
                return;
            }

            if (managedSession.terminating.get()) {
                managedSession.ready.completeExceptionally(new java.util.concurrent.CancellationException("session closed while connecting"));
                this.close(managedSession, null);
                return;
            }

            final Channel secondary = transport.secondaryChannel();
            if (secondary == null || !secondary.isActive()) {
                final IllegalStateException error =
                        new IllegalStateException("secondary backend channel became inactive after connect");
                managedSession.ready.completeExceptionally(error);
                this.close(managedSession, error);
                return;
            }
            secondary.closeFuture().addListener(future -> {
                if (session.lifecycleState() == SessionLifecycleState.CONNECTED) {
                    this.close(managedSession,
                            new IllegalStateException("secondary backend closed unexpectedly"));
                } else {
                    this.close(managedSession, null);
                }
            });
            secondary.eventLoop().schedule(() -> {
                if (session.lifecycleState() == SessionLifecycleState.CONNECTED
                        && session.protocolState() != ProtocolState.PLAY) {
                    this.close(managedSession, new java.util.concurrent.TimeoutException(
                            "secondary LOGIN/CONFIGURATION did not reach PLAY within 30 seconds"));
                }
            }, 30, TimeUnit.SECONDS);

            String handshakeHost = endpoint.host();
            int handshakePort = endpoint.port();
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
                    .thenCompose(nothing -> runtime.send(
                            transport.envelope(PacketDirection.SERVERBOUND, loginHello)))
                    .whenComplete((nothing, sendError) -> {
                        if (sendError != null) {
                            managedSession.ready.completeExceptionally(sendError);
                            this.close(managedSession, sendError);
                        } else {
                            managedSession.ready.complete(null);
                        }
                    });
        });

    }
    /**
     * Adds an opt-in route from the primary client's serverbound PLAY packets to one
     * secondary session. Packets continue to the primary backend as usual; a serialized
     * copy is sent to the secondary connection to avoid sharing mutable Packet instances
     * across Netty event loops.
     */
    public PacketRoutingSubscription routePrimaryPackets(
            final UUID sessionId,
            final Predicate<Packet> filter,
            final Consumer<Throwable> errorHandler
    ) {
        Objects.requireNonNull(sessionId, "sessionId");
        Objects.requireNonNull(filter, "filter");
        Objects.requireNonNull(errorHandler, "errorHandler");
        final ManagedSession target = this.managed.get(sessionId);
        if (target == null || target.terminating.get()) {
            throw new IllegalStateException("backend session is not active");
        }
        final Channel primaryBackend = target.primary.getChannel();
        if (primaryBackend == null || !primaryBackend.isOpen()) {
            throw new IllegalStateException("primary backend channel is not open");
        }

        final String handlerName = "playerkernel-route-" + UUID.randomUUID();
        final ChannelOutboundHandlerAdapter packetTap = new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(
                    final ChannelHandlerContext context,
                    final Object message,
                    final ChannelPromise promise
            ) throws Exception {
                if (message instanceof Packet packet
                        && !(packet instanceof C2SPlayKeepAlivePacket)
                        && !target.terminating.get()
                        && target.session.lifecycleState() == SessionLifecycleState.CONNECTED
                        && target.session.protocolState() == ProtocolState.PLAY
                        && target.primary.getP2sConnectionState() == ConnectionState.PLAY) {
                    try {
                        if (filter.test(packet)) {
                            final PacketEnvelope<Packet> encoded =
                                    target.transport.envelope(PacketDirection.SERVERBOUND, packet);
                            final PacketEnvelope<Packet> isolated = new PacketEnvelope<>(
                                    target.session.id(), PacketDirection.SERVERBOUND,
                                    encoded.protocolState(), encoded.protocolVersion(), encoded.packetId(),
                                    encoded.packetType().orElse(null), null, encoded.payload()
                            );
                            target.runtime.send(isolated).whenComplete((ignored, error) -> {
                                if (error != null) reportRouteError(errorHandler, error);
                            });
                        }
                    } catch (final Throwable error) {
                        reportRouteError(errorHandler, error);
                    }
                }
                context.write(message, promise);
            }
        };
        final AtomicReference<PacketRoutingSubscription> self = new AtomicReference<>();
        final PacketRoutingSubscription subscription = new PacketRoutingSubscription(() -> {
            try {
                if (primaryBackend.eventLoop().inEventLoop()) {
                    primaryBackend.pipeline().remove(handlerName);
                } else {
                    primaryBackend.eventLoop().execute(() -> { if (primaryBackend.pipeline().context(handlerName) != null) primaryBackend.pipeline().remove(handlerName); });
                }
            } catch (final RuntimeException ignored) {
                // The primary event loop may already be shutting down.
            }
            target.routes.remove(self.get());
        });
        self.set(subscription);
        target.routes.add(subscription);
        if (target.terminating.get()) {
            subscription.close();
            throw new IllegalStateException("backend session began closing while route was being registered");
        }
        try {
            final Runnable register = () -> {
                if (subscription.isClosed()) {
                    return;
                }
                if (!primaryBackend.isOpen() || target.terminating.get()) {
                    subscription.close();
                    return;
                }
                if (primaryBackend.pipeline().context(MCPipeline.HANDLER_HANDLER_NAME) == null) {
                    subscription.close();
                    reportRouteError(errorHandler,
                            new IllegalStateException("ViaProxy primary packet handler is not installed"));
                    return;
                }
                primaryBackend.pipeline().addBefore(MCPipeline.HANDLER_HANDLER_NAME, handlerName, packetTap);
            };
            if (primaryBackend.eventLoop().inEventLoop()) {
                register.run();
            } else {
                primaryBackend.eventLoop().execute(register);
            }
        } catch (final RuntimeException error) {
            subscription.close();
            throw error;
        }
        return subscription;
    }

    private static void reportRouteError(
            final Consumer<Throwable> errorHandler,
            final Throwable error
    ) {
        try {
            errorHandler.accept(error);
        } catch (final Throwable reportingError) {
            reportingError.printStackTrace();
        }
    }

    public CompletionStage<Void> closeAll() {
        final CompletableFuture<?>[] closes = this.managed.values().stream()
                .map(session -> this.close(session, null))
                .map(CompletionStage::toCompletableFuture)
                .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(closes);
    }

    private void handleInbound(final ManagedSession managedSession, final PacketEnvelope<Packet> envelope) {
        final Packet packet = envelope.decodedPacket().orElse(null);
        if (packet == null) {
            return;
        }
        if (packet instanceof S2CLoginCompressionPacket compression) {
            final Channel channel = managedSession.transport.secondaryChannel();
            if (channel != null) {
                channel.attr(net.raphimc.netminecraft.constants.MCPipeline.COMPRESSION_THRESHOLD_ATTRIBUTE_KEY)
                        .set(compression.compressionThreshold);
            }
        } else if (packet instanceof S2CLoginHelloPacket encryptionRequest) {
            this.close(managedSession, new IllegalStateException(
                    "backend requires online authentication (serverId=" + encryptionRequest.serverId + ")"));
        } else if (packet instanceof S2CLoginDisconnectPacket disconnect) {
            this.close(managedSession, new IllegalStateException("backend rejected LOGIN: " + disconnect.reason));
        } else if (packet instanceof S2CLoginGameProfilePacket) {
            if (envelope.protocolVersion() < 764) {
                try {
                    managedSession.transport.advanceLegacyLoginToPlay();
                    managedSession.session.advanceProtocolState(ProtocolState.PLAY);
                } catch (final Throwable error) {
                    this.close(managedSession, error);
                }
            } else {
                this.send(managedSession, new C2SLoginAcknowledgedPacket(), () ->
                        managedSession.session.advanceProtocolState(ProtocolState.CONFIGURATION));
            }
        } else if (packet instanceof S2CConfigSelectKnownPacksPacket) {
            this.send(managedSession, new C2SConfigSelectKnownPacksPacket(List.of()), null);
        } else if (packet instanceof S2CConfigCookieRequestPacket cookie) {
            this.send(managedSession, new C2SConfigCookieResponsePacket(cookie.key, null), null);
        } else if (packet instanceof S2CConfigKeepAlivePacket keepAlive) {
            this.send(managedSession, new C2SConfigKeepAlivePacket(keepAlive.id), null);
        } else if (packet instanceof S2CConfigDisconnectPacket disconnect) {
            this.close(managedSession,
                    new IllegalStateException("backend rejected CONFIGURATION: " + disconnect.reason));
        } else if (packet instanceof S2CConfigFinishConfigurationPacket) {
            this.send(managedSession, new C2SConfigFinishConfigurationPacket(), () ->
                    managedSession.session.advanceProtocolState(ProtocolState.PLAY));
        } else if (packet instanceof S2CPlayKeepAlivePacket keepAlive) {
            this.send(managedSession, new C2SPlayKeepAlivePacket(keepAlive.id), null);
        }
    }

    private void send(final ManagedSession managedSession, final Packet packet, final Runnable afterSend) {
        final CompletionStage<Void> sending;
        try {
            sending = managedSession.publicSession.send(packet);
        } catch (final Throwable error) {
            this.close(managedSession, error);
            return;
        }
        sending.whenComplete((ignored, error) -> {
            if (error != null) {
                this.close(managedSession, error);
            } else if (afterSend != null
                    && managedSession.session.lifecycleState() == SessionLifecycleState.CONNECTED) {
                try {
                    afterSend.run();
                } catch (final Throwable stateError) {
                    this.close(managedSession, stateError);
                }
            }
        });
    }

    private CompletionStage<Void> close(final ManagedSession managedSession, final Throwable cause) {
        if (!managedSession.terminating.compareAndSet(false, true)) {
            return managedSession.closeFuture;
        }
        if (managedSession.subscription != null) {
            managedSession.subscription.close();
        }
        managedSession.routes.forEach(PacketRoutingSubscription::close);
        managedSession.routes.clear();
        if (cause != null) {
            managedSession.session.markFailed(cause);
        }
        if (!managedSession.connecting.get()) {
            managedSession.ready.completeExceptionally(cause != null
                    ? cause
                    : new java.util.concurrent.CancellationException("session closed before connect"));
        }
        final CompletionStage<Void> closing = managedSession.runtime.closeAsync();
        closing.whenComplete((ignored, error) -> {
            this.managed.remove(managedSession.session.id(), managedSession);
            this.registry.remove(managedSession.session.id(), managedSession.publicSession.handle());
            if (error != null) {
                managedSession.closeFuture.completeExceptionally(error);
            } else {
                managedSession.closeFuture.complete(null);
            }
        });
        return managedSession.closeFuture;
    }

    private static void validatePlayerName(final String playerName) {
        Objects.requireNonNull(playerName, "playerName");
        if (!playerName.matches("[A-Za-z0-9_]{1,16}")) {
            throw new IllegalArgumentException("offline player name must contain 1-16 ASCII letters, digits or underscores");
        }
    }

    private static final class ManagedSession {
        private final BackendSession session;
        private final ViaProxyBackendTransport transport;
        private final BackendSessionRuntime<Packet> runtime;
        private final ViaProxyBackendSession publicSession;
        @SuppressWarnings("unused")
        private final ProxyConnection primary;
        private final AtomicBoolean terminating = new AtomicBoolean();
        private final AtomicBoolean connecting = new AtomicBoolean();
        private final CompletableFuture<Void> ready;
        private final C2SLoginHelloPacket loginHello;
        private final java.util.concurrent.CopyOnWriteArrayList<PacketRoutingSubscription> routes =
                new java.util.concurrent.CopyOnWriteArrayList<>();
        private final CompletableFuture<Void> closeFuture = new CompletableFuture<>();
        private PacketEventDispatcher.Subscription subscription;

        private ManagedSession(
                final BackendSession session,
                final ViaProxyBackendTransport transport,
                final BackendSessionRuntime<Packet> runtime,
                final ViaProxyBackendSession publicSession,
                final ProxyConnection primary,
                final C2SLoginHelloPacket loginHello,
                final CompletableFuture<Void> ready
        ) {
            this.session = session;
            this.transport = transport;
            this.runtime = runtime;
            this.publicSession = publicSession;
            this.primary = primary;
            this.loginHello = loginHello;
            this.ready = ready;
        }
    }
}
