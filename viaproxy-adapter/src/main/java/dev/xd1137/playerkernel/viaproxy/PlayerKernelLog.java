package dev.xd1137.playerkernel.viaproxy;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.UUID;

/**
 * Small dependency-free logger for the ViaProxy adapter.
 *
 * Every line uses the same columns so session and routing diagnostics remain
 * readable when mixed with ViaProxy's own output.
 */
final class PlayerKernelLog {
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private static final boolean TRACE_PACKETS =
            Boolean.getBoolean("playerkernel.log.packetTrace");

    private PlayerKernelLog() {
    }

    static boolean packetTraceEnabled() {
        return TRACE_PACKETS;
    }

    static void session(
            final UUID sessionId,
            final String playerName,
            final String event,
            final String detail
    ) {
        write("SESSION", sessionId, playerName, event, detail);
    }

    static void route(
            final UUID sessionId,
            final String playerName,
            final String event,
            final String detail
    ) {
        write("ROUTE", sessionId, playerName, event, detail);
    }

    static void lifecycle(
            final UUID sessionId,
            final String playerName,
            final String event,
            final String detail
    ) {
        write("LIFECYCLE", sessionId, playerName, event, detail);
    }

    static void plugin(final String event, final String detail) {
        write("PLUGIN", null, "-", event, detail);
    }

    private static void write(
            final String category,
            final UUID sessionId,
            final String playerName,
            final String event,
            final String detail
    ) {
        final String id = sessionId == null ? "-" : sessionId.toString();
        final String safeName = playerName == null ? "-" : playerName;
        System.out.printf(
                Locale.ROOT,
                "%s [PlayerKernel] %-9s session=%-36s player=%-16s event=%-18s %s%n",
                LocalTime.now().format(TIME),
                category,
                id,
                safeName,
                event,
                detail == null ? "" : detail
        );
    }
}
