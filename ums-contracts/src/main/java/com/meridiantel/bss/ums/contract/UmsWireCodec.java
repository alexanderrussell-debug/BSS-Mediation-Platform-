package com.meridiantel.bss.ums.contract;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;

import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Schema;
import org.apache.avro.message.BinaryMessageDecoder;
import org.apache.avro.message.BinaryMessageEncoder;
import org.apache.avro.message.SchemaStore;
import org.apache.avro.specific.SpecificData;
import org.apache.avro.specific.SpecificRecord;

import com.meridiantel.bss.ums.avro.DecodedFileEvent;
import com.meridiantel.bss.ums.avro.EnrichRequestEvent;
import com.meridiantel.bss.ums.avro.EnrichedBatchEvent;
import com.meridiantel.bss.ums.avro.EnrichedRecordEvent;
import com.meridiantel.bss.ums.avro.UsageRawEvent;
import com.meridiantel.bss.ums.avro.UsageRejectedEvent;

/**
 * Kafka value encoding: Avro single-object encoding (2-byte marker C3 01, 8-byte CRC-64-AVRO
 * fingerprint of the writer schema, binary body). The fingerprint names the exact schema version,
 * so no schema registry is needed; values written with any released version are resolved to the
 * current generated class. Values written with an unknown schema fail with UncheckedIOException.
 */
public final class UmsWireCodec<T extends SpecificRecord> {

    public static final UmsWireCodec<UsageRawEvent> USAGE_RAW =
            new UmsWireCodec<>(UmsTopics.USAGE_RAW, UsageRawEvent.getClassSchema());
    public static final UmsWireCodec<UsageRejectedEvent> USAGE_REJECTED =
            new UmsWireCodec<>(UmsTopics.USAGE_REJECTED, UsageRejectedEvent.getClassSchema());
    public static final UmsWireCodec<DecodedFileEvent> USAGE_FILES =
            new UmsWireCodec<>(UmsTopics.USAGE_FILES, DecodedFileEvent.getClassSchema());
    public static final UmsWireCodec<EnrichRequestEvent> USAGE_ENRICH =
            new UmsWireCodec<>(UmsTopics.USAGE_ENRICH, EnrichRequestEvent.getClassSchema());
    public static final UmsWireCodec<EnrichedRecordEvent> USAGE_ENRICHED =
            new UmsWireCodec<>(UmsTopics.USAGE_ENRICHED, EnrichedRecordEvent.getClassSchema());
    public static final UmsWireCodec<EnrichedBatchEvent> USAGE_ENRICHED_BATCHES =
            new UmsWireCodec<>(UmsTopics.USAGE_ENRICHED_BATCHES, EnrichedBatchEvent.getClassSchema());

    private final String topic;
    private final BinaryMessageEncoder<T> encoder;
    private final BinaryMessageDecoder<T> decoder;

    private UmsWireCodec(String topic, Schema current) {
        this.topic = topic;
        SpecificData model = SpecificData.getForSchema(current);
        SchemaStore.Cache store = new SchemaStore.Cache();
        for (Schema s : SchemaVersions.released(topic)) {
            store.addSchema(s);
        }
        this.encoder = new BinaryMessageEncoder<>(model, current);
        this.decoder = new BinaryMessageDecoder<>(model, current, store);
    }

    public String topic() {
        return topic;
    }

    /** {@link UmsTopics#HEADER_SCHEMA} value for values written by {@link #encode}. */
    public String schemaHeader() {
        return SchemaVersions.header(topic);
    }

    public byte[] encode(T value) {
        try {
            ByteBuffer b = encoder.encode(value);
            byte[] out = new byte[b.remaining()];
            b.get(out);
            return out;
        } catch (IOException e) {
            throw new UncheckedIOException(topic + ": cannot encode " + value, e);
        }
    }

    public T decode(byte[] value) {
        try {
            return decoder.decode(value);
        } catch (AvroRuntimeException e) {
            // BadHeaderException (not single-object encoded), MissingSchemaException (unknown writer schema)
            throw new UncheckedIOException(topic + ": cannot decode value: " + e.getMessage(), new IOException(e));
        } catch (IOException e) {
            throw new UncheckedIOException(topic + ": cannot decode value", e);
        }
    }
}
