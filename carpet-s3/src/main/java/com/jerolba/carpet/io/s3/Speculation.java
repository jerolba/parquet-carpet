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

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

/**
 * The speculative read of one row group: a set of ranges issued ahead of the
 * reader's request. Immutable once built; the only mutable state is the claim
 * and cancellation flag of each range.
 * <p>
 * An atomic claim decides the destination of each range: either the reader,
 * when the range is handed over on a hit, or the discard path, which cancels
 * the read if it did not start yet. A range handed over is therefore never
 * cancelled. Buffers are allocated in the heap and need no explicit release.
 * </p>
 */
final class Speculation {

    private final int rowGroup;
    private final List<PrefetchedRange> ranges;

    Speculation(int rowGroup, List<PrefetchedRange> ranges) {
        this.rowGroup = rowGroup;
        this.ranges = List.copyOf(ranges);
    }

    int rowGroup() {
        return rowGroup;
    }

    long totalBytes() {
        long total = 0;
        for (PrefetchedRange range : ranges) {
            total += range.length();
        }
        return total;
    }

    PrefetchedRange find(Predicate<PrefetchedRange> predicate) {
        for (PrefetchedRange range : ranges) {
            if (predicate.test(range)) {
                return range;
            }
        }
        return null;
    }

    /**
     * Discards every range not yet claimed by the reader: pending reads are
     * cancelled before they start.
     *
     * @return the number of bytes discarded
     */
    long discard() {
        long discarded = 0;
        for (PrefetchedRange range : ranges) {
            if (range.discard()) {
                discarded += range.length();
            }
        }
        return discarded;
    }

    /**
     * One speculatively read range and its future buffer.
     */
    static final class PrefetchedRange {

        private final long offset;
        private final int length;
        private final CompletableFuture<ByteBuffer> future;
        private final AtomicBoolean cancelled;
        private final AtomicBoolean claimed = new AtomicBoolean(false);

        PrefetchedRange(long offset, int length, CompletableFuture<ByteBuffer> future, AtomicBoolean cancelled) {
            this.offset = offset;
            this.length = length;
            this.future = future;
            this.cancelled = cancelled;
        }

        long offset() {
            return offset;
        }

        int length() {
            return length;
        }

        long end() {
            return offset + length;
        }

        CompletableFuture<ByteBuffer> future() {
            return future;
        }

        boolean covers(long rangeOffset, int rangeLength) {
            return rangeOffset >= offset && rangeOffset + rangeLength <= end();
        }

        /**
         * Takes ownership of the range. Only the first caller succeeds.
         */
        boolean claim() {
            return claimed.compareAndSet(false, true);
        }

        /**
         * Claims the range for disposal: the read is cancelled if it has not started.
         *
         * @return true if this call took ownership, false if the range was already
         *         claimed
         */
        boolean discard() {
            if (!claim()) {
                return false;
            }
            cancelled.set(true);
            return true;
        }

        @Override
        public String toString() {
            return String.format("prefetched[%,d - %,d)", offset, end());
        }
    }

}
