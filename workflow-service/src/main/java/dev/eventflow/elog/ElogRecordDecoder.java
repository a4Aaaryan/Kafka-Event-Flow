package dev.eventflow.elog;

import com.google.protobuf.ByteString;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

public final class ElogRecordDecoder {
    static final int MAX_VALUE_BYTES = 64 * 1024;
    private static final int MAX_KEY_BYTES = 36;
    private static final int OVERHEAD = 48;
    private static final int MAX_NATIVE_LENGTH = 16 * 1024 * 1024;

    public record LogRecord(long offset, int leaderEpoch, long timestampMs, long producerId,
                            int sequence, String key, String value) {}

    static final class InvalidFrame extends IllegalArgumentException {
        final int recordIndex;

        InvalidFrame(int recordIndex, String reason) {
            super(reason);
            this.recordIndex = recordIndex;
        }
    }

    public List<LogRecord> decode(ByteString bytes) {
        ByteBuffer data = bytes.asReadOnlyByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
        var records = new ArrayList<LogRecord>();
        while (data.hasRemaining()) {
            int index = records.size();
            if (data.remaining() < Integer.BYTES) {
                throw new InvalidFrame(index, "Truncated record length");
            }
            long length = Integer.toUnsignedLong(data.getInt());
            if (length < OVERHEAD - Integer.BYTES || length > MAX_NATIVE_LENGTH
                    || length > OVERHEAD - Integer.BYTES + MAX_KEY_BYTES + MAX_VALUE_BYTES) {
                throw new InvalidFrame(index, "Record length exceeds workflow frame limits");
            }
            if (length > data.remaining()) {
                throw new InvalidFrame(index, "Truncated record body");
            }
            int end = data.position() + (int) length;
            long expectedCrc = Integer.toUnsignedLong(data.getInt());
            var crc = new CRC32();
            crc.update(data.duplicate().limit(end));
            if (crc.getValue() != expectedCrc) {
                throw new InvalidFrame(index, "Record CRC-32 mismatch");
            }

            long offset = data.getLong();
            int epoch = data.getInt();
            long timestamp = data.getLong();
            long producer = data.getLong();
            int sequence = data.getInt();
            long keyLength = Integer.toUnsignedLong(data.getInt());
            if (keyLength > MAX_KEY_BYTES || keyLength + Integer.BYTES > end - data.position()) {
                throw new InvalidFrame(index, "Invalid key length");
            }
            String key = readUtf8(data, (int) keyLength, index);
            long valueLength = Integer.toUnsignedLong(data.getInt());
            if (valueLength > MAX_VALUE_BYTES || valueLength != end - data.position()) {
                throw new InvalidFrame(index, "Invalid value length");
            }
            String value = readUtf8(data, (int) valueLength, index);
            records.add(new LogRecord(offset, epoch, timestamp, producer, sequence, key, value));
        }
        return List.copyOf(records);
    }

    private static String readUtf8(ByteBuffer data, int length, int index) {
        var bytes = ByteString.copyFrom(data, length);
        if (!bytes.isValidUtf8()) {
            throw new InvalidFrame(index, "Record field is not valid UTF-8");
        }
        return bytes.toStringUtf8();
    }
}
