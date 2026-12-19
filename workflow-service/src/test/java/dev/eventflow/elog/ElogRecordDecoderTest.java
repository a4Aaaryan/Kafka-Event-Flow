package dev.eventflow.elog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.zip.CRC32;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ElogRecordDecoderTest {
    private final ElogRecordDecoder decoder = new ElogRecordDecoder();

    @Test
    void decodesConcatenatedNativeRecordsIncludingEmptyFields() throws IOException {
        var records = decoder.decode(ByteString.copyFrom(nativeFixture()));
        assertThat(records).containsExactly(
                new ElogRecordDecoder.LogRecord(7, 3, 1700000000000L, 42, 9,
                        "74adb184-2e88-44d6-a993-1954e980c8ba", "{\"description\":\"caf\u00e9\"}"),
                new ElogRecordDecoder.LogRecord(8, 4, 1700000000001L, -1, -1, "", ""));
        assertThat(decoder.decode(ByteString.EMPTY)).isEmpty();
    }

    @Test
    void rejectsUnsignedOverflowTruncationAndTrailingBytes() throws IOException {
        byte[] original = nativeFixture();
        byte[] badLength = original.clone();
        buffer(badLength).putInt(-1);
        rejects(badLength, "length");
        rejects(Arrays.copyOf(original, original.length - 1), "Truncated");
        rejects(Arrays.copyOf(original, original.length + 1), "Truncated");
        rejects(Arrays.copyOf(original, 3), "Truncated");
    }

    @Test
    void rejectsBadCrcAndMalformedFieldsEvenWithAValidCrc() throws IOException {
        byte[] badCrc = nativeFixture();
        badCrc[16] ^= 1;
        rejects(badCrc, "CRC-32");

        byte[] badKeyLength = nativeFixture();
        buffer(badKeyLength).putInt(40, -1);
        fixFirstCrc(badKeyLength);
        rejects(badKeyLength, "key length");

        byte[] badValueLength = nativeFixture();
        buffer(badValueLength).putInt(80, 1);
        fixFirstCrc(badValueLength);
        rejects(badValueLength, "value length");

        byte[] badUtf8 = nativeFixture();
        badUtf8[44] = (byte) 0xff;
        fixFirstCrc(badUtf8);
        rejects(badUtf8, "UTF-8");

        byte[] badValueUtf8 = nativeFixture();
        badValueUtf8[84] = (byte) 0xff;
        fixFirstCrc(badValueUtf8);
        rejects(badValueUtf8, "UTF-8");
    }

    private void rejects(byte[] bytes, String reason) {
        assertThatThrownBy(() -> decoder.decode(ByteString.copyFrom(bytes)))
                .isInstanceOf(ElogRecordDecoder.InvalidFrame.class).hasMessageContaining(reason);
    }

    static byte[] nativeFixture() throws IOException {
        try (var input = ElogRecordDecoderTest.class.getResourceAsStream("/fixtures/native-records.hex")) {
            return HexFormat.of().parseHex(new String(input.readAllBytes(), StandardCharsets.US_ASCII).strip());
        }
    }

    private static ByteBuffer buffer(byte[] bytes) {
        return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
    }

    private static void fixFirstCrc(byte[] bytes) {
        var crc = new CRC32();
        crc.update(bytes, 8, buffer(bytes).getInt() - 4);
        buffer(bytes).putInt(4, (int) crc.getValue());
    }
}
