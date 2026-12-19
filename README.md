# PlayerKernel

PlayerKernel is an independent Minecraft backend-session runtime.

The goal is to create, own, and manage backend sessions alongside an existing client session. A PlayerKernel session must have its own protocol state, packet pipeline, identity/login context, lifecycle, and packet I/O. It must not take ownership of or overwrite the primary client's ViaProxy session.

## Design principles

- **Independent session ownership:** every backend session owns its backend channel and protocol/session state.
- **No implicit client forwarding:** receiving a packet on a kernel session does not automatically forward it to the primary client.
- **Protocol-aware events:** packet events retain direction, connection state, protocol version, packet ID, mapped packet type, decoded packet (when available), and raw payload.
- **Unknown packets remain useful:** an absent packet decoder must not discard the packet ID or raw payload.
- **Event-loop safety:** the ViaProxy/Netty adapter is responsible for dispatching session I/O on the owning channel event loop.
- **Explicit lifecycle:** connect, login, configuration, play, disconnect, and failure are observable state transitions.
- **Test the core without a Minecraft server:** API and lifecycle behavior should have unit tests; protocol integration is tested separately.

## Current verified foundation

Experiments in the separate Temporary-test repository established that:

1. ViaProxy's client-to-proxy and proxy-to-server channels are distinct.
2. A second ProxyConnection can be bound to the existing client channel while opening its own backend channel, without replacing the primary connection's session attribute.
3. The secondary connection can complete an independent STATUS request/ping round-trip.
4. An offline-mode secondary session can complete LOGIN and CONFIGURATION and switch its own packet registry to PLAY.
5. ViaCodec translates packets on the secondary pipeline. The remaining gameplay packet gaps were traced to NetMinecraft's decoder registry coverage, not a missing ViaCodec pass.
6. NetMinecraft's UnknownPacket retains the packet ID and complete raw payload. The default registry does not yet decode most gameplay packet classes.

These are integration experiment results, not yet a public PlayerKernel API or a claim that arbitrary gameplay packets can already be routed.

## Development stages

1. Establish a transport-neutral packet/session API and unit tests.
2. Implement the ViaProxy adapter using the verified secondary-connection construction path.
3. Add packet event dispatch for both decoded packets and raw/unknown packets.
4. Add explicit session lifecycle and outbound packet APIs.
5. Validate bidirectional PLAY traffic and isolation against real clients/backends.
6. Document supported protocol/runtime combinations and compatibility boundaries.

## Session core

The transport-neutral session model currently includes:

- `BackendEndpoint`: validated host/port value object.
- `BackendSession`: stable session ID, endpoint, lifecycle state, protocol state, and failure cause.
- `SessionLifecycleState`: NEW, CONNECTING, CONNECTED, CLOSING, CLOSED, and FAILED.
- Lifecycle and protocol state are independent. A connected session advances through HANDSHAKING to STATUS or LOGIN, then LOGIN to CONFIGURATION to PLAY.

The session model does not own a socket yet. The upcoming transport SPI will connect this state model to a ViaProxy-backed implementation without adding ViaProxy or Netty dependencies to the core.

## Transport SPI

The core transport boundary consists of:

- `BackendTransport<P>`: asynchronously opens a connection to a `BackendEndpoint`.
- `BackendConnection<P>`: sends serverbound packet envelopes, closes the owned connection, and reports whether it is open.
- `PacketReceiver<P>`: receives clientbound packet envelopes from that backend.
- `BackendSessionRuntime<P>`: owns one session's transport connection, validates session identity and packet direction, and publishes inbound packets through the session event dispatcher.

The runtime is covered by fake-transport tests, including asynchronous connect, inbound/outbound packet flow, connect failure, and close-during-connect. No real network adapter is included yet.

## ViaProxy adapter

The optional `:viaproxy-adapter` module binds the core transport SPI to ViaProxy's
`ProxyConnection`, `Proxy2ServerChannelInitializer`, Netty channel, and NetMinecraft
packet registry. It deliberately creates a second `ProxyConnection` on the primary
client channel without calling `setClientVersion()`, which would replace the primary
client-channel packet registry.

The adapter is excluded from the default core build. Compile it against the exact
ViaProxy runtime jar used by the local proxy installation:

```powershell
gradle -PviaProxyJar="E:\\path\\to\\ViaProxy.jar" :viaproxy-adapter:build
```

The resulting plugin jar includes the transport-neutral PlayerKernel core classes.
Its initial integration harness performs a second STATUS handshake/request/ping after
a client login, then closes the secondary session. This validates the adapter and event
bridge before migrating the independently tested LOGIN/CONFIGURATION flow.

The ViaProxy adapter is intentionally compiled against a user-supplied runtime jar
rather than a guessed Maven coordinate or a separately versioned set of ViaProxy
internals. The default Java-only core build remains independent of ViaProxy.

## Project layout

- src/main/java/dev/xd1137/playerkernel: transport-neutral API and core.
- ViaProxy-specific integration will live in a separate package and will be added only after its dependency and runtime contracts are pinned down.
- src/test: deterministic unit tests for the core.

## Build

Requires JDK 21 and Gradle.

    gradle clean test

The project intentionally starts without a compile-time dependency on ViaProxy or NetMinecraft. This keeps the core API testable and prevents experimental reflection/runtime details from leaking into the public surface.
