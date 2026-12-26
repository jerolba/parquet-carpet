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

import static com.jerolba.carpet.io.s3.Cancellation.NEVER_CANCELLED;
import static java.util.Comparator.comparingLong;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.apache.parquet.bytes.ByteBufferAllocator;
import org.apache.parquet.io.ParquetFileRange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Abstract base class for reading Parquet file ranges from S3.
 * <p>
 * Implements vectored I/O by grouping ranges that are close together (within
 * {@code RANGE_GAP} bytes) into a single contiguous read span, reducing the
 * number of S3 requests. Each subclass defines how a span is physically read.
 * </p>
 * <p>
 * Spans can be read with a cooperative cancellation flag, see
 * {@link #readSpan}. Implementations check the flag before starting each
 * physical request and skip work that is no longer wanted; a request already in
 * flight is never interrupted. Reads requested through {@code readVectored} are
 * never cancelled.
 * </p>
 */
abstract class RangeReader implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(RangeReader.class);

    /** Ranges closer than this many bytes are read as a single span. */
    static final int RANGE_GAP = 1024 * 1024; // 1 MB

    /**
     * Maximum size of a span produced by merging close ranges. It matches
     * parquet-java's default maximum allocation size and
     * {@link ParallelReader#CHUNK_SIZE}. A single requested range larger than
     * this is kept as its own span.
     */
    static final int MAX_MERGED_SPAN = ParallelReader.CHUNK_SIZE; // 8 MB

    /**
     * Read the specified ranges from the Parquet file, using vectored I/O to
     * minimize the number of S3 requests. Ranges that are close together (within
     * {@code RANGE_GAP} bytes) will be merged into a single read, up to
     * {@link #MAX_MERGED_SPAN} bytes.
     *
     * The resulting ByteBuffers for each range will be provided via the range's
     * data read future, which will complete when the data is available. The caller
     * is responsible for managing the lifecycle of the returned ByteBuffers,
     * including releasing them when no longer needed.
     *
     * @param ranges    the list of file ranges to read
     * @param allocator the ByteBuffer allocator to use for reading data
     * @throws IOException if an I/O error occurs during reading
     */
    void readVectored(List<ParquetFileRange> ranges, ByteBufferAllocator allocator) throws IOException {
        if (ranges.isEmpty()) {
            return;
        }
        List<GroupRanges> rangesGroups = mergeCloseRanges(ranges);
        for (GroupRanges group : rangesGroups) {
            int totalLength = group.totalLength();
            if (group.size() > 1) {
                logger.debug("readVectored() - Merging {} ranges into single read: offset={}, length={}",
                        group.size(), group.startOffset(), totalLength);
            }

            CompletableFuture<ByteBuffer> spanFuture = readSpan(allocator, group.startOffset(), totalLength,
                    NEVER_CANCELLED);

            for (ParquetFileRange range : group) {
                int sliceOffset = group.sliceOffset(range);
                if (sliceOffset == 0 && range.getLength() == totalLength) {
                    range.setDataReadFuture(spanFuture);
                } else {
                    range.setDataReadFuture(spanFuture.thenApply(buf -> buf.slice(sliceOffset, range.getLength())));
                }
            }
        }
    }

    private List<GroupRanges> mergeCloseRanges(List<ParquetFileRange> ranges) {
        List<ParquetFileRange> sorted = new ArrayList<>(ranges);
        sorted.sort(comparingLong(ParquetFileRange::getOffset));

        List<GroupRanges> groups = new ArrayList<>();
        int groupStartIndex = 0;
        long groupStart = sorted.get(0).getOffset();
        long groupEnd = groupStart + sorted.get(0).getLength();

        for (int i = 1; i < sorted.size(); i++) {
            ParquetFileRange curr = sorted.get(i);
            long currEnd = curr.getOffset() + curr.getLength();
            long gap = curr.getOffset() - groupEnd;
            long mergedEnd = Math.max(groupEnd, currEnd);
            if (gap <= RANGE_GAP && mergedEnd - groupStart <= MAX_MERGED_SPAN) {
                groupEnd = mergedEnd;
            } else {
                groups.add(new GroupRanges(sorted.subList(groupStartIndex, i), groupStart, groupEnd));
                groupStartIndex = i;
                groupStart = curr.getOffset();
                groupEnd = currEnd;
            }
        }
        groups.add(new GroupRanges(sorted.subList(groupStartIndex, sorted.size()), groupStart, groupEnd));
        return groups;
    }

    /**
     * Reads a contiguous span of the file into a newly allocated buffer.
     *
     * @param allocator allocator for the resulting buffer
     * @param offset    file position of the first byte
     * @param length    number of bytes to read
     * @param cancelled cooperative cancellation flag, checked before each physical
     *                  read starts
     * @return a future completed with a buffer positioned at 0 and limited to
     *         {@code length}
     * @throws IOException if a synchronous implementation fails to read
     */
    abstract CompletableFuture<ByteBuffer> readSpan(ByteBufferAllocator allocator, long offset, int length,
            Cancellation cancelled) throws IOException;

    @Override
    public abstract void close();

    /**
     * A group of {@link ParquetFileRange} objects that can be downloaded together.
     * Provides utility methods to calculate total length and individual slice
     * offsets relative to the start of the group.
     */
    private static class GroupRanges implements Iterable<ParquetFileRange> {

        private final List<ParquetFileRange> ranges;
        private final long startOffset;
        private final long endOffset;

        GroupRanges(List<ParquetFileRange> ranges, long startOffset, long endOffset) {
            this.ranges = ranges;
            this.startOffset = startOffset;
            this.endOffset = endOffset;
        }

        int size() {
            return ranges.size();
        }

        long startOffset() {
            return startOffset;
        }

        int totalLength() {
            return Math.toIntExact(endOffset - startOffset);
        }

        int sliceOffset(ParquetFileRange range) {
            return Math.toIntExact(range.getOffset() - startOffset);
        }

        @Override
        public Iterator<ParquetFileRange> iterator() {
            return ranges.iterator();
        }
    }
}
