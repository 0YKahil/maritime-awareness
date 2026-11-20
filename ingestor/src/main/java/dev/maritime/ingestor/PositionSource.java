package dev.maritime.ingestor;

import dev.maritime.common.RawEnvelope;

import java.util.function.Consumer;

/** A source of raw AIS messages. */
interface PositionSource extends AutoCloseable {

    String name();

    void start(Consumer<RawEnvelope> sink);

    boolean isConnected();

    @Override
    void close();
}
