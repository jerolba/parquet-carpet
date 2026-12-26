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
package com.jerolba.carpet.reader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;

import org.apache.parquet.bytes.ByteBufferAllocator;
import org.apache.parquet.hadoop.VectoredReadExecutor;
import org.apache.parquet.io.DelegatingSeekableInputStream;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.ParquetFileRange;
import org.apache.parquet.io.SeekableInputStream;
import org.junit.jupiter.api.Test;

import com.jerolba.carpet.CarpetReader;
import com.jerolba.carpet.CarpetWriter;

class CarpetReaderVectoredReadTest {

    private static final String THREAD_NAME = "custom-vectored-read";

    record Row(int id, String name) {
    }

    private final List<Row> rows = IntStream.range(0, 100).mapToObj(i -> new Row(i, "name " + i)).toList();

    @Test
    void vectoredReadsUseTheConfiguredExecutor() throws IOException {
        var inputFile = new VectoredInputFile(write(rows));
        ExecutorService pool = Executors.newSingleThreadExecutor(task -> new Thread(task, THREAD_NAME));
        try {
            var reader = new CarpetReader.Builder<>(inputFile, Row.class)
                    .withVectoredReadExecutor(new VectoredReadExecutor(pool, 1))
                    .build();

            assertEquals(rows, reader.toList());
            assertEquals(Set.of(THREAD_NAME), inputFile.vectoredReadThreads);
            assertFalse(pool.isShutdown(), "the executor is owned by the caller");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void vectoredReadsUseTheDefaultPoolWhenExecutorIsNull() throws IOException {
        var inputFile = new VectoredInputFile(write(rows));

        var reader = new CarpetReader.Builder<>(inputFile, Row.class)
                .withVectoredReadExecutor(null)
                .build();

        assertEquals(rows, reader.toList());
        assertEquals(1, inputFile.vectoredReadThreads.size());
        assertFalse(inputFile.vectoredReadThreads.contains(THREAD_NAME));
        assertFalse(inputFile.vectoredReadThreads.contains(Thread.currentThread().getName()));
    }

    private static byte[] write(List<Row> rows) throws IOException {
        var output = new ByteArrayOutputStream();
        try (var writer = new CarpetWriter<>(output, Row.class)) {
            writer.write(rows);
        }
        assertTrue(output.size() > 0);
        return output.toByteArray();
    }

    /**
     * In memory file that supports vectored reads and records the threads that
     * request them.
     */
    private static class VectoredInputFile implements InputFile {

        private final byte[] content;
        private final Set<String> vectoredReadThreads = ConcurrentHashMap.newKeySet();

        VectoredInputFile(byte[] content) {
            this.content = content;
        }

        @Override
        public long getLength() {
            return content.length;
        }

        @Override
        public SeekableInputStream newStream() {
            var input = new ByteArrayInputStream(content);
            return new DelegatingSeekableInputStream(input) {

                @Override
                public long getPos() {
                    return content.length - input.available();
                }

                @Override
                public void seek(long newPos) {
                    input.reset();
                    input.skip(newPos);
                }

                @Override
                public boolean readVectoredAvailable(ByteBufferAllocator allocator) {
                    return true;
                }

                @Override
                public void readVectored(List<ParquetFileRange> ranges, ByteBufferAllocator allocator) {
                    vectoredReadThreads.add(Thread.currentThread().getName());
                    for (ParquetFileRange range : ranges) {
                        ByteBuffer buffer = allocator.allocate(range.getLength());
                        buffer.put(content, (int) range.getOffset(), range.getLength());
                        buffer.flip();
                        range.setDataReadFuture(CompletableFuture.completedFuture(buffer));
                    }
                }
            };
        }
    }

}
