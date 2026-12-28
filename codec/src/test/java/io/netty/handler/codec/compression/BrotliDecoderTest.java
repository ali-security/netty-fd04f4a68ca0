/*
 * Copyright 2021 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */

package io.netty.handler.codec.compression;

import com.aayushatharva.brotli4j.encoder.BrotliOutputStream;
import com.aayushatharva.brotli4j.encoder.Encoder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.ByteProcessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class BrotliDecoderTest {

    private static Random RANDOM;
    private static final byte[] BYTES_SMALL = new byte[256];
    private static final byte[] BYTES_LARGE = new byte[256 * 1024];
    private static byte[] COMPRESSED_BYTES_SMALL;
    private static byte[] COMPRESSED_BYTES_LARGE;

    @BeforeAll
    static void setUp() {
        try {
            Brotli.ensureAvailability();

            RANDOM = new Random();
            fillArrayWithCompressibleData(BYTES_SMALL);
            fillArrayWithCompressibleData(BYTES_LARGE);
            COMPRESSED_BYTES_SMALL = compress(BYTES_SMALL);
            COMPRESSED_BYTES_LARGE = compress(BYTES_LARGE);
        } catch (Throwable throwable) {
            throw new ExceptionInInitializerError(throwable);
        }
    }

    private static final ByteBuf WRAPPED_BYTES_SMALL = Unpooled.unreleasableBuffer(
            Unpooled.wrappedBuffer(BYTES_SMALL)).asReadOnly();
    private static final ByteBuf WRAPPED_BYTES_LARGE = Unpooled.unreleasableBuffer(
            Unpooled.wrappedBuffer(BYTES_LARGE)).asReadOnly();

    private static void fillArrayWithCompressibleData(byte[] array) {
        for (int i = 0; i < array.length; i++) {
            array[i] = i % 4 != 0 ? 0 : (byte) RANDOM.nextInt();
        }
    }

    private static byte[] compress(byte[] data) throws IOException {
        ByteArrayOutputStream os = new ByteArrayOutputStream();
        BrotliOutputStream brotliOs = new BrotliOutputStream(os);
        brotliOs.write(data);
        brotliOs.close();
        return os.toByteArray();
    }

    private EmbeddedChannel channel;

    @BeforeEach
    public void initChannel() {
        channel = new EmbeddedChannel(new BrotliDecoder());
    }

    @AfterEach
    public void destroyChannel() {
        if (channel != null) {
            channel.finishAndReleaseAll();
            channel = null;
        }
    }

    public static ByteBuf[] smallData() {
        ByteBuf heap = Unpooled.wrappedBuffer(COMPRESSED_BYTES_SMALL);
        ByteBuf direct = Unpooled.directBuffer(COMPRESSED_BYTES_SMALL.length);
        direct.writeBytes(COMPRESSED_BYTES_SMALL);
        return new ByteBuf[]{heap, direct};
    }

    public static ByteBuf[] largeData() {
        ByteBuf heap = Unpooled.wrappedBuffer(COMPRESSED_BYTES_LARGE);
        ByteBuf direct = Unpooled.directBuffer(COMPRESSED_BYTES_LARGE.length);
        direct.writeBytes(COMPRESSED_BYTES_LARGE);
        return new ByteBuf[]{heap, direct};
    }

    @ParameterizedTest
    @MethodSource("smallData")
    public void testDecompressionOfSmallChunkOfData(ByteBuf data) {
        testDecompression(WRAPPED_BYTES_SMALL.duplicate(), data);
    }

    @ParameterizedTest
    @MethodSource("largeData")
    public void testDecompressionOfLargeChunkOfData(ByteBuf data) {
        testDecompression(WRAPPED_BYTES_LARGE.duplicate(), data);
    }

    @ParameterizedTest
    @MethodSource("largeData")
    public void testDecompressionOfBatchedFlowOfData(ByteBuf data) {
        testDecompressionOfBatchedFlow(WRAPPED_BYTES_LARGE, data);
    }

    private void testDecompression(final ByteBuf expected, final ByteBuf data) {
        assertTrue(channel.writeInbound(data));

        ByteBuf decompressed = readDecompressed(channel);
        assertEquals(expected, decompressed);

        decompressed.release();
    }

    private void testDecompressionOfBatchedFlow(final ByteBuf expected, final ByteBuf data) {
        final int compressedLength = data.readableBytes();
        int written = 0, length = RANDOM.nextInt(100);
        while (written + length < compressedLength) {
            ByteBuf compressedBuf = data.retainedSlice(written, length);
            channel.writeInbound(compressedBuf);
            written += length;
            length = RANDOM.nextInt(100);
        }
        ByteBuf compressedBuf = data.slice(written, compressedLength - written);
        assertTrue(channel.writeInbound(compressedBuf.retain()));

        ByteBuf decompressedBuf = readDecompressed(channel);
        assertEquals(expected, decompressedBuf);

        decompressedBuf.release();
        data.release();
    }

    private static ByteBuf readDecompressed(final EmbeddedChannel channel) {
        CompositeByteBuf decompressed = Unpooled.compositeBuffer();
        ByteBuf msg;
        while ((msg = channel.readInbound()) != null) {
            decompressed.addComponent(true, msg);
        }
        return decompressed;
    }

    @ParameterizedTest
    @CsvSource({
            "524288, 18, 1000000",
            "524288, 18, 1",
            "100000, 10, 1000000",
            "100000, 10, 1",
            "1048576, 10, 1000000",
            "1048576, 10, 3",
    })
    public void testDecompressionOfHighlyCompressibleData(int length, int window, int chunkSize) throws Exception {
        // a long run of zeros compresses to a few bytes, and the decoder has to produce many windows of output
        // after all input was consumed
        byte[] compressed = Encoder.compress(new byte[length], new Encoder.Parameters().setWindow(window));

        long decompressedLength = 0;
        for (int i = 0; i < compressed.length; i += chunkSize) {
            int n = Math.min(chunkSize, compressed.length - i);
            channel.writeInbound(channel.alloc().buffer(n).writeBytes(compressed, i, n));
            decompressedLength += readZeros(channel);
        }
        assertFalse(channel.finish());
        assertEquals(length, decompressedLength);
    }

    @Test
    public void testDecompressionOfTruncatedHighlyCompressibleData() throws Exception {
        byte[] compressed = Encoder.compress(new byte[1048576], new Encoder.Parameters().setWindow(10));

        channel.writeInbound(Unpooled.wrappedBuffer(compressed, 0, compressed.length - 1));
        assertTrue(readZeros(channel) < 1048576);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1})
    public void testDecompressionWithNonPositiveDefaultMaxForwardBytes(int defaultMaxForwardBytes) throws Exception {
        byte[] compressed = Encoder.compress(new byte[1048576], new Encoder.Parameters().setWindow(10));

        EmbeddedChannel ch = new EmbeddedChannel(new BrotliDecoder(8 * 1024, 0, defaultMaxForwardBytes));
        try {
            assertTrue(ch.writeInbound(Unpooled.wrappedBuffer(compressed)));
            int parts = 0;
            long n = 0;
            ByteBuf msg;
            while ((msg = ch.readInbound()) != null) {
                try {
                    assertTrue(msg.isReadable());
                    assertTrue(msg.readableBytes() <= BrotliDecoder.DEFAULT_OUTPUT_BUFFER_SIZE);
                    for (int i = msg.readerIndex(); i < msg.writerIndex(); i++) {
                        assertEquals(0, msg.getByte(i));
                    }
                    n += msg.readableBytes();
                    parts++;
                } finally {
                    msg.release();
                }
            }
            assertEquals(1048576, n);
            // The 1 KiB window keeps every pull small, so forwarding each pull gives far more parts than buffers of
            // DEFAULT_OUTPUT_BUFFER_SIZE would.
            assertTrue(parts > 1048576 / BrotliDecoder.DEFAULT_OUTPUT_BUFFER_SIZE, "parts: " + parts);
            assertFalse(ch.finish());
        } finally {
            ch.finishAndReleaseAll();
        }
    }

    @Test
    public void testDefaultDecoderBoundsDecompressedBufferSize() throws Exception {
        // A brotli bomb: a few hundred bytes that expand into 16 MiB using the largest standard window, so a single
        // pull from the native decoder can hand out megabytes at once.
        int length = 16 * 1024 * 1024;
        byte[] compressed = Encoder.compress(new byte[length],
                new Encoder.Parameters().setQuality(5).setWindow(24));
        assertTrue(compressed.length < 64 * 1024);

        int maxBufferSize = CompressionUtil.DEFAULT_MAX_FORWARD_BYTES > 0 ?
                CompressionUtil.DEFAULT_MAX_FORWARD_BYTES : BrotliDecoder.DEFAULT_OUTPUT_BUFFER_SIZE;
        assertTrue(channel.writeInbound(Unpooled.wrappedBuffer(compressed)));
        assertEquals(length, readZeros(channel, maxBufferSize));
        assertFalse(channel.finish());
    }

    @ParameterizedTest
    @CsvSource({
            "1048576, 10, 64",
            "1048576, 10, 1000",
            "4194304, 22, 4096",
            "4194304, 22, 65536",
            "16777216, 24, 100000",
    })
    public void testOutputBufferSizeBoundsDecompressedBufferSize(int length, int window, int outputBufferSize)
            throws Exception {
        byte[] compressed = Encoder.compress(new byte[length],
                new Encoder.Parameters().setQuality(5).setWindow(window));

        EmbeddedChannel ch = new EmbeddedChannel(new BrotliDecoder(8 * 1024, outputBufferSize));
        try {
            assertTrue(ch.writeInbound(Unpooled.wrappedBuffer(compressed)));
            assertEquals(length, readZeros(ch, outputBufferSize));
            assertFalse(ch.finish());
        } finally {
            ch.finishAndReleaseAll();
        }
    }

    @ParameterizedTest
    @MethodSource("largeData")
    public void testDecompressionOfLargeChunkOfDataWithSmallOutputBufferSize(ByteBuf data) {
        final int outputBufferSize = 1000;
        EmbeddedChannel ch = new EmbeddedChannel(new BrotliDecoder(8 * 1024, outputBufferSize));
        try {
            assertTrue(ch.writeInbound(data));
            CompositeByteBuf decompressed = Unpooled.compositeBuffer(Integer.MAX_VALUE);
            try {
                ByteBuf msg;
                while ((msg = ch.readInbound()) != null) {
                    assertTrue(msg.readableBytes() <= outputBufferSize, "size: " + msg.readableBytes());
                    decompressed.addComponent(true, msg);
                }
                assertEquals(WRAPPED_BYTES_LARGE.duplicate(), decompressed);
            } finally {
                decompressed.release();
            }
            assertFalse(ch.finish());
        } finally {
            ch.finishAndReleaseAll();
        }
    }

    @Test
    public void testNewDecoderWithMaxAllocation() throws Exception {
        int length = 4 * 1024 * 1024;
        byte[] compressed = Encoder.compress(new byte[length],
                new Encoder.Parameters().setQuality(5).setWindow(22));

        EmbeddedChannel ch = new EmbeddedChannel(BrotliDecoder.newDecoderWithMaxAllocation(1024));
        try {
            assertTrue(ch.writeInbound(Unpooled.wrappedBuffer(compressed)));
            assertEquals(length, readZeros(ch, 1024));
            assertFalse(ch.finish());
        } finally {
            ch.finishAndReleaseAll();
        }

        // 0 falls back to the decoder's default output cap
        ch = new EmbeddedChannel(BrotliDecoder.newDecoderWithMaxAllocation(0));
        try {
            assertTrue(ch.writeInbound(Unpooled.wrappedBuffer(compressed)));
            int maxBufferSize = CompressionUtil.DEFAULT_MAX_FORWARD_BYTES > 0 ?
                    CompressionUtil.DEFAULT_MAX_FORWARD_BYTES : BrotliDecoder.DEFAULT_OUTPUT_BUFFER_SIZE;
            assertEquals(length, readZeros(ch, maxBufferSize));
            assertFalse(ch.finish());
        } finally {
            ch.finishAndReleaseAll();
        }

        assertThrows(IllegalArgumentException.class, new Executable() {
            @Override
            public void execute() {
                BrotliDecoder.newDecoderWithMaxAllocation(-1);
            }
        });
    }

    @Test
    public void testInvalidBufferSizes() {
        assertThrows(IllegalArgumentException.class, new Executable() {
            @Override
            public void execute() {
                new BrotliDecoder(8 * 1024, 0);
            }
        });
        assertThrows(IllegalArgumentException.class, new Executable() {
            @Override
            public void execute() {
                new BrotliDecoder(8 * 1024, -1);
            }
        });
        assertThrows(IllegalArgumentException.class, new Executable() {
            @Override
            public void execute() {
                new BrotliDecoder(0, 1024);
            }
        });
        assertThrows(IllegalArgumentException.class, new Executable() {
            @Override
            public void execute() {
                new BrotliDecoder(-1);
            }
        });
    }

    @Test
    public void testZeroInputBufferSizeUsesDefault() {
        EmbeddedChannel ch = new EmbeddedChannel(new BrotliDecoder(0));
        try {
            assertTrue(ch.writeInbound(Unpooled.wrappedBuffer(COMPRESSED_BYTES_SMALL)));
            ByteBuf decompressed = readDecompressed(ch);
            try {
                assertEquals(WRAPPED_BYTES_SMALL.duplicate(), decompressed);
            } finally {
                decompressed.release();
            }
        } finally {
            ch.finishAndReleaseAll();
        }
    }

    private static long readZeros(EmbeddedChannel channel) {
        long n = 0;
        ByteBuf msg;
        while ((msg = channel.readInbound()) != null) {
            try {
                assertEquals(-1, msg.forEachByte(ByteProcessor.FIND_NON_NUL));
                n += msg.readableBytes();
            } finally {
                msg.release();
            }
        }
        return n;
    }

    private static long readZeros(EmbeddedChannel channel, int maxBufferSize) {
        long n = 0;
        ByteBuf msg;
        while ((msg = channel.readInbound()) != null) {
            try {
                assertTrue(msg.isReadable());
                if (msg.readableBytes() > maxBufferSize) {
                    throw new AssertionError("decompressed buffer of " + msg.readableBytes() +
                            " bytes exceeds the configured maximum of " + maxBufferSize + " bytes");
                }
                assertEquals(-1, msg.forEachByte(ByteProcessor.FIND_NON_NUL));
                n += msg.readableBytes();
            } finally {
                msg.release();
            }
        }
        return n;
    }
}
