package dev.xd1137.playerkernel.viaproxy;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class PlayPacketDecoderTest {
    @Test
    void moveEntityRotationRoundTripsProtocol777FieldsExactly() {
        final S2CPlayMoveEntityRotPacket original =
                new S2CPlayMoveEntityRotPacket(300, true, (byte) 0xC0, (byte) 0x20);
        final ByteBuf payload = Unpooled.buffer();
        try {
            original.write(payload, 777);
            final S2CPlayMoveEntityRotPacket decoded = new S2CPlayMoveEntityRotPacket();
            decoded.read(payload, 777);
            assertEquals(300, decoded.entityId());
            assertTrue(decoded.onGround());
            assertEquals((byte) 0xC0, decoded.yaw());
            assertEquals((byte) 0x20, decoded.pitch());
            assertEquals(270.0F, decoded.yawDegrees());
            assertEquals(45.0F, decoded.pitchDegrees());
            assertEquals(0, payload.readableBytes());
        } finally { payload.release(); }
    }

    @Test
    void rotateHeadRoundTripsProtocol777FieldsExactly() {
        final S2CPlayRotateHeadPacket original = new S2CPlayRotateHeadPacket(16384, (byte) 0x80);
        final ByteBuf payload = Unpooled.buffer();
        try {
            original.write(payload, 777);
            final S2CPlayRotateHeadPacket decoded = new S2CPlayRotateHeadPacket();
            decoded.read(payload, 777);
            assertEquals(16384, decoded.entityId());
            assertEquals((byte) 0x80, decoded.headYaw());
            assertEquals(180.0F, decoded.headYawDegrees());
            assertEquals(0, payload.readableBytes());
        } finally { payload.release(); }
    }

    @Test
    void decodersRejectOtherProtocolVersions() {
        final ByteBuf payload = Unpooled.buffer();
        try {
            assertThrows(IllegalArgumentException.class, () -> new S2CPlayMoveEntityRotPacket().read(payload, 776));
            assertThrows(IllegalArgumentException.class, () -> new S2CPlayRotateHeadPacket().write(payload, 776));
        } finally { payload.release(); }
    }

    @Test
    void moveEntityRotationRejectsTruncatedVarInt() {
        final ByteBuf payload = Unpooled.wrappedBuffer(new byte[]{(byte) 0x80});
        try {
            assertThrows(IllegalArgumentException.class, () -> new S2CPlayMoveEntityRotPacket().read(payload, 777));
        } finally { payload.release(); }
    }

    @Test
    void decodersRejectUnexpectedTrailingBytes() {
        final ByteBuf payload = Unpooled.wrappedBuffer(new byte[]{0x01, 0x10, 0x20, 0x30});
        try {
            assertThrows(IllegalArgumentException.class, () -> new S2CPlayRotateHeadPacket().read(payload, 777));
        } finally { payload.release(); }
    }
}
