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
package com.jerolba.carpet.jmh;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import com.jerolba.carpet.CarpetReader;
import com.jerolba.carpet.CarpetWriter;

/**
 * Reads a whole file per operation. Divide {@code gc.alloc.rate.norm} (run with
 * {@code -prof gc}) by {@link #ROWS} to get the bytes allocated per row.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 2, jvmArgs = { "-Xms2g", "-Xmx2g" })
public class ReadRecordBenchmark {

    public static final int ROWS = 500_000;

    /** Distinct values per column of {@link #boxedDictionaryFile}. */
    public static final int DISTINCT = 1_000;

    public record Numeric(long id, int count, long timestamp, double price, double amount,
            float ratio, boolean active, short code, byte flag, int quantity) {
    }

    public record Mixed(long id, String name, int age, double score, boolean active) {
    }

    public record Boxed(Long id, Integer count, Long timestamp, Double price, Double amount,
            Float ratio, Boolean active, Short code, Byte flag, Integer quantity) {
    }

    private File numericFile;
    private File mixedFile;
    private File boxedFile;
    private File boxedDictionaryFile;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        Random rnd = new Random(42);
        numericFile = Files.createTempFile("numeric", ".parquet").toFile();
        try (OutputStream os = new FileOutputStream(numericFile);
                var writer = new CarpetWriter<>(os, Numeric.class)) {
            for (int i = 0; i < ROWS; i++) {
                writer.write(new Numeric(rnd.nextLong(), rnd.nextInt(), rnd.nextLong(), rnd.nextDouble(),
                        rnd.nextDouble() * 1000, rnd.nextFloat(), rnd.nextBoolean(), (short) rnd.nextInt(),
                        (byte) rnd.nextInt(), rnd.nextInt(1_000_000)));
            }
        }
        rnd = new Random(42);
        mixedFile = Files.createTempFile("mixed", ".parquet").toFile();
        try (OutputStream os = new FileOutputStream(mixedFile);
                var writer = new CarpetWriter<>(os, Mixed.class)) {
            for (int i = 0; i < ROWS; i++) {
                writer.write(new Mixed(rnd.nextLong(), "name-" + rnd.nextInt(10_000), rnd.nextInt(100),
                        rnd.nextDouble(), rnd.nextBoolean()));
            }
        }
        rnd = new Random(42);
        boxedFile = Files.createTempFile("boxed", ".parquet").toFile();
        try (OutputStream os = new FileOutputStream(boxedFile);
                var writer = new CarpetWriter<>(os, Boxed.class)) {
            for (int i = 0; i < ROWS; i++) {
                writer.write(new Boxed(rnd.nextLong(), rnd.nextInt(), rnd.nextLong(), rnd.nextDouble(),
                        rnd.nextDouble() * 1000, rnd.nextFloat(), rnd.nextBoolean(), (short) rnd.nextInt(),
                        (byte) rnd.nextInt(), rnd.nextInt(1_000_000)));
            }
        }
    }

    /**
     * Same record as {@link #boxedFile}, with at most {@link #DISTINCT} values per
     * column, so the columns stay dictionary encoded. Values are outside the
     * range that {@code Integer.valueOf} and {@code Long.valueOf} cache.
     */
    @Setup(Level.Trial)
    public void setupDictionary() throws IOException {
        Random rnd = new Random(42);
        boxedDictionaryFile = Files.createTempFile("boxedDictionary", ".parquet").toFile();
        try (OutputStream os = new FileOutputStream(boxedDictionaryFile);
                var writer = new CarpetWriter<>(os, Boxed.class)) {
            for (int i = 0; i < ROWS; i++) {
                int v = 1_000 + rnd.nextInt(DISTINCT);
                writer.write(new Boxed(v * 1_000_003L, v, v * 7_919L, v / 7.0, v * 3.5, v / 3.0F,
                        rnd.nextBoolean(), (short) v, (byte) v, v + rnd.nextInt(2)));
            }
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        numericFile.delete();
        mixedFile.delete();
        boxedFile.delete();
        boxedDictionaryFile.delete();
    }

    @Benchmark
    public void readNumeric(Blackhole bh) {
        for (Numeric row : new CarpetReader<>(numericFile, Numeric.class)) {
            bh.consume(row);
        }
    }

    @Benchmark
    public void readMixed(Blackhole bh) {
        for (Mixed row : new CarpetReader<>(mixedFile, Mixed.class)) {
            bh.consume(row);
        }
    }

    @Benchmark
    public void readBoxed(Blackhole bh) {
        for (Boxed row : new CarpetReader<>(boxedFile, Boxed.class)) {
            bh.consume(row);
        }
    }

    @Benchmark
    public void readBoxedDictionary(Blackhole bh) {
        for (Boxed row : new CarpetReader<>(boxedDictionaryFile, Boxed.class)) {
            bh.consume(row);
        }
    }

}
