/**
 * Copyright 2026 Jerónimo López Bezanilla
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.jerolba.carpet.io.s3;

import static com.jerolba.carpet.io.s3.SeekableReaderHelper.heapAllocator;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.apache.parquet.bytes.ByteBufferAllocator;
import org.apache.parquet.io.ParquetFileRange;
import org.junit.jupiter.api.Test;

class RangeReaderTest {

    private record Span(long offset, int length) {
    }

    /**
     * RangeReader that records every span it is asked to read and completes it
     * immediately with a buffer whose bytes encode the file position.
     */
    private static final class RecordingRangeReader extends RangeReader {

        private final List<Span> spans = Collections.synchronizedList(new ArrayList<>());

        @Override
        CompletableFuture<ByteBuffer> readSpan(ByteBufferAllocator allocator, long offset, int length,
                Cancellation cancelled) {
            spans.add(new Span(offset, length));
            ByteBuffer buffer = allocator.allocate(length);
            if (length <= 100_000) {
                for (int i = 0; i < length; i++) {
                    buffer.put(i, (byte) ((offset + i) % 251));
                }
            }
            return CompletableFuture.completedFuture(buffer);
        }

        List<Span> spans() {
            synchronized (spans) {
                return List.copyOf(spans);
            }
        }

        @Override
        public void close() {
        }
    }

    private static void assertFileData(List<ParquetFileRange> ranges) throws Exception {
        for (ParquetFileRange range : ranges) {
            ByteBuffer buffer = range.getDataReadFuture().get(5, TimeUnit.SECONDS);
            byte[] actual = new byte[buffer.remaining()];
            buffer.duplicate().get(actual);
            byte[] expected = new byte[range.getLength()];
            for (int i = 0; i < expected.length; i++) {
                expected[i] = (byte) ((range.getOffset() + i) % 251);
            }
            assertArrayEquals(expected, actual, "data of " + range);
        }
    }

    @Test
    void rangesAtOffsetsBeyondIntegerMaxValueAreMergedWithLongArithmetic() throws Exception {
        long base = 3L * 1024 * 1024 * 1024; // 3 GiB
        ParquetFileRange first = new ParquetFileRange(base, 100);
        ParquetFileRange second = new ParquetFileRange(base + 200, 150);
        ParquetFileRange third = new ParquetFileRange(base + 400, 50);
        RecordingRangeReader reader = new RecordingRangeReader();

        reader.readVectored(List.of(third, first, second), heapAllocator());

        assertEquals(List.of(new Span(base, 450)), reader.spans());
        assertFileData(List.of(first, second, third));
    }

    @Test
    void mergedSpansAreCappedAtMaxSpan() throws Exception {
        long base = 3L * 1024 * 1024 * 1024; // 3 GiB
        int rangeLength = 1024 * 1024;
        List<ParquetFileRange> ranges = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            ranges.add(new ParquetFileRange(base + (long) i * rangeLength, rangeLength));
        }
        RecordingRangeReader reader = new RecordingRangeReader();

        reader.readVectored(ranges, heapAllocator());

        int maxSpan = RangeReader.MAX_MERGED_SPAN;
        assertEquals(List.of(
                new Span(base, maxSpan),
                new Span(base + maxSpan, maxSpan),
                new Span(base + 2L * maxSpan, 4 * rangeLength)), reader.spans());
        for (ParquetFileRange range : ranges) {
            ByteBuffer buffer = range.getDataReadFuture().get(5, TimeUnit.SECONDS);
            assertEquals(rangeLength, buffer.remaining());
        }
    }

    @Test
    void oversizedSingleRangeStaysStandalone() throws IOException {
        int hugeLength = RangeReader.MAX_MERGED_SPAN + 123;
        long before = 1_000;
        long huge = 100_000;
        long after = huge + hugeLength + 50;
        ParquetFileRange beforeRange = new ParquetFileRange(before, 100);
        ParquetFileRange hugeRange = new ParquetFileRange(huge, hugeLength);
        ParquetFileRange afterRange = new ParquetFileRange(after, 200);
        RecordingRangeReader reader = new RecordingRangeReader();

        reader.readVectored(List.of(afterRange, hugeRange, beforeRange), heapAllocator());

        assertEquals(List.of(
                new Span(before, 100),
                new Span(huge, hugeLength),
                new Span(after, 200)), reader.spans());
    }

    @Test
    void gapLargerThanRangeGapSplitsSpans() throws IOException {
        long base = 10_000;
        ParquetFileRange first = new ParquetFileRange(base, 100);
        ParquetFileRange second = new ParquetFileRange(base + 100 + RangeReader.RANGE_GAP + 1, 100);
        RecordingRangeReader reader = new RecordingRangeReader();

        reader.readVectored(List.of(first, second), heapAllocator());

        assertEquals(List.of(
                new Span(base, 100),
                new Span(base + 100 + RangeReader.RANGE_GAP + 1, 100)), reader.spans());
    }

}
