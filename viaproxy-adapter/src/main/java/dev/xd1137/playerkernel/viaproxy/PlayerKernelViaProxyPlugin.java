package dev.xd1137.playerkernel.viaproxy;

import dev.xd1137.playerkernel.packet.Packet;
import dev.xd1137.playerkernel.session.BackendSessionRegistry;
import net.raphimc.viaproxy.ViaProxy;
import net.raphimc.viaproxy.plugins.ViaProxyPlugin;
import net.raphimc.viaproxy.plugins.events.ClientLoggedInEvent;
import net.raphimc.viaproxy.proxy.session.ProxyConnection;

import java.util.UUID;
import java.util.function.Consumer;

/** ViaProxy entry point that exposes the PlayerKernel backend session manager. */
public final class PlayerKernelViaProxyPlugin extends ViaProxyPlugin {
    private static final BackendSessionRegistry<net.raphimc.netminecraft.packet.Packet> SESSION_REGISTRY =
            new BackendSessionRegistry<>();
    private static final ViaProxyBackendSessionManager SESSION_MANAGER =
            new ViaProxyBackendSessionManager(SESSION_REGISTRY);

    /** Registry of independently managed secondary backend sessions. */
    public static BackendSessionRegistry<net.raphimc.netminecraft.packet.Packet> sessions() {
        return SESSION_REGISTRY;
    }

    /** Factory/manager for creating additional independent sessions from a live primary connection. */
    public static ViaProxyBackendSessionManager manager() {
        return SESSION_MANAGER;
    }

    @Override
    public void onEnable() {
        System.out.println("[PlayerKernel] ViaProxy adapter loaded; backend session API ready.");
        ViaProxy.EVENT_MANAGER.register(
                (Consumer<ClientLoggedInEvent>) event -> this.startDefaultProbe(event.getProxyConnection()),
                ClientLoggedInEvent.class
        );
    }

    @Override
    public void onDisable() {
        SESSION_MANAGER.closeAll().whenComplete((ignored, error) -> {
            if (error != null) {
                System.out.println("[PlayerKernel] Failed to close all backend sessions: " + error);
            }
        });
    }

    private void startDefaultProbe(final ProxyConnection primary) {
        final String playerName = "PKProbe"
                + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        try {
            final ViaProxyBackendSession session = SESSION_MANAGER.createOfflineSession(primary, playerName);
            session.ready().whenComplete((ignored, error) -> {
                if (error != null) {
                    System.out.println("[PlayerKernel] Default secondary session failed: " + error);
                } else {
                    System.out.println("[PlayerKernel] Default secondary session entered LOGIN: "
                            + session.id() + " (" + playerName + ")");
                }
            });
        } catch (final Throwable error) {
            System.out.println("[PlayerKernel] Could not create default secondary session: " + error);
        }
    }
}
