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
package com.jerolba.carpet.impl.read.converter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import com.jerolba.carpet.ParquetWriterTest;

class BoxedDictionaryConverterTest {

    /**
     * A dictionary whose entry {@code i} is {@code values[i]}, readable with any
     * decode method, so each converter shows which one it uses.
     */
    private static Dictionary dictionary(long... values) {
        return new Dictionary(Encoding.PLAIN_DICTIONARY) {
            @Override
            public int getMaxId() {
                return values.length - 1;
            }

            @Override
            public int decodeToInt(int id) {
                return (int) values[id];
            }

            @Override
            public long decodeToLong(int id) {
                return values[id] + 1_000_000_000_000L;
            }

            @Override
            public float decodeToFloat(int id) {
                return values[id] + 0.5F;
            }

            @Override
            public double decodeToDouble(int id) {
                return values[id] + 0.25;
            }
        };
    }

    private final List<Object> received = new ArrayList<>();

    /**
     * Reads entries 0, 1 and 0 of a dictionary, checking that both reads of
     * entry 0 return the same instance.
     */
    private List<Object> readAll(BoxedDictionaryConverter converter) {
        converter.setDictionary(dictionary(300, 7));
        converter.addValueFromDictionary(0);
        converter.addValueFromDictionary(1);
        converter.addValueFromDictionary(0);
        assertSame(received.get(0), received.get(2));
        return received;
    }

    @Nested
    class Integers {

        @Test
        void fromInt32() {
            assertEquals(List.of(300, 7, 300),
                    readAll(new ToIntegerConverter(received::add, PrimitiveTypeName.INT32)));
        }

        @Test
        void fromInt64() {
            assertEquals(List.of((int) 1_000_000_000_300L, (int) 1_000_000_000_007L, (int) 1_000_000_000_300L),
                    readAll(new ToIntegerConverter(received::add, PrimitiveTypeName.INT64)));
        }

        @Test
        void plainValues() {
            var converter = new ToIntegerConverter(received::add, PrimitiveTypeName.INT32);
            converter.addInt(1);
            converter.addLong(2L);
            assertEquals(List.of(1, 2), received);
        }
    }

    @Nested
    class Longs {

        @Test
        void fromInt64() {
            assertEquals(List.of(1_000_000_000_300L, 1_000_000_000_007L, 1_000_000_000_300L),
                    readAll(new ToLongConverter(received::add, PrimitiveTypeName.INT64)));
        }

        @Test
        void fromInt32() {
            assertEquals(List.of(300L, 7L, 300L),
                    readAll(new ToLongConverter(received::add, PrimitiveTypeName.INT32)));
        }

        @Test
        void plainValues() {
            var converter = new ToLongConverter(received::add, PrimitiveTypeName.INT64);
            converter.addLong(1L);
            converter.addInt(2);
            assertEquals(List.of(1L, 2L), received);
        }
    }

    @Nested
    class Floats {

        @Test
        void fromFloat() {
            assertEquals(List.of(300.5F, 7.5F, 300.5F),
                    readAll(new ToFloatConverter(received::add, PrimitiveTypeName.FLOAT)));
        }

        @Test
        void fromDouble() {
            assertEquals(List.of(300.25F, 7.25F, 300.25F),
                    readAll(new ToFloatConverter(received::add, PrimitiveTypeName.DOUBLE)));
        }

        @Test
        void fromInt32() {
            assertEquals(List.of(300.0F, 7.0F, 300.0F),
                    readAll(new ToFloatConverter(received::add, PrimitiveTypeName.INT32)));
        }

        @Test
        void fromInt64() {
            assertEquals(List.of(1_000_000_000_300.0F, 1_000_000_000_007.0F, 1_000_000_000_300.0F),
                    readAll(new ToFloatConverter(received::add, PrimitiveTypeName.INT64)));
        }

        @Test
        void plainValues() {
            var converter = new ToFloatConverter(received::add, PrimitiveTypeName.FLOAT);
            converter.addFloat(1.5F);
            converter.addDouble(2.5);
            converter.addInt(3);
            converter.addLong(4L);
            assertEquals(List.of(1.5F, 2.5F, 3.0F, 4.0F), received);
        }
    }

    @Nested
    class Doubles {

        @Test
        void fromDouble() {
            assertEquals(List.of(300.25, 7.25, 300.25),
                    readAll(new ToDoubleConverter(received::add, PrimitiveTypeName.DOUBLE)));
        }

        @Test
        void fromFloat() {
            assertEquals(List.of(300.5, 7.5, 300.5),
                    readAll(new ToDoubleConverter(received::add, PrimitiveTypeName.FLOAT)));
        }

        @Test
        void fromInt32() {
            assertEquals(List.of(300.0, 7.0, 300.0),
                    readAll(new ToDoubleConverter(received::add, PrimitiveTypeName.INT32)));
        }

        @Test
        void fromInt64() {
            assertEquals(List.of(1_000_000_000_300.0, 1_000_000_000_007.0, 1_000_000_000_300.0),
                    readAll(new ToDoubleConverter(received::add, PrimitiveTypeName.INT64)));
        }

        @Test
        void plainValues() {
            var converter = new ToDoubleConverter(received::add, PrimitiveTypeName.DOUBLE);
            converter.addDouble(1.5);
            converter.addFloat(2.5F);
            converter.addInt(3);
            converter.addLong(4L);
            assertEquals(List.of(1.5, 2.5, 3.0, 4.0), received);
        }
    }

    @Nested
    class PrimitiveOrBoxed {

        /**
         * A primitive slot of every type, which records the raw values it receives
         * and fails if it is handed a boxed value.
         */
        private class Slot implements Consumer<Object>, PrimitiveSink.OfInt, PrimitiveSink.OfLong,
                PrimitiveSink.OfFloat, PrimitiveSink.OfDouble {

            @Override
            public void accept(int value) {
                received.add("int " + value);
            }

            @Override
            public void accept(long value) {
                received.add("long " + value);
            }

            @Override
            public void accept(float value) {
                received.add("float " + value);
            }

            @Override
            public void accept(double value) {
                received.add("double " + value);
            }

            @Override
            public void accept(Object value) {
                throw new AssertionError("Boxed value " + value);
            }
        }

        @Test
        void primitiveSlotReceivesRawValuesAndNoDictionary() {
            var slot = new Slot();
            List<BoxedDictionaryConverter> converters = List.of(
                    new ToIntegerConverter(slot, PrimitiveTypeName.INT32),
                    new ToLongConverter(slot, PrimitiveTypeName.INT64),
                    new ToFloatConverter(slot, PrimitiveTypeName.FLOAT),
                    new ToDoubleConverter(slot, PrimitiveTypeName.DOUBLE));
            for (var converter : converters) {
                assertFalse(converter.hasDictionarySupport(), converter.getClass().getSimpleName());
                converter.addInt(3);
            }
            assertEquals(List.of("int 3", "long 3", "float 3.0", "double 3.0"), received);
        }

        @Test
        void boxedConsumerUsesTheDictionary() {
            List<BoxedDictionaryConverter> converters = List.of(
                    new ToIntegerConverter(received::add, PrimitiveTypeName.INT32),
                    new ToLongConverter(received::add, PrimitiveTypeName.INT64),
                    new ToFloatConverter(received::add, PrimitiveTypeName.FLOAT),
                    new ToDoubleConverter(received::add, PrimitiveTypeName.DOUBLE));
            for (var converter : converters) {
                assertTrue(converter.hasDictionarySupport(), converter.getClass().getSimpleName());
            }
        }

        @Test
        void eachDictionaryReplacesThePreviousOne() {
            var converter = new ToDoubleConverter(received::add, PrimitiveTypeName.DOUBLE);
            converter.setDictionary(dictionary(1));
            converter.addValueFromDictionary(0);
            converter.setDictionary(dictionary(7));
            converter.addValueFromDictionary(0);

            assertEquals(List.of(1.25, 7.25), received);
        }
    }

    @Nested
    class ReadFromFile {

        record Written(int id, Integer integer, Long longValue, Float floatValue, Double doubleValue,
                int primitiveInt, long primitiveLong, float primitiveFloat, double primitiveDouble,
                List<Long> list) {
        }

        @Test
        void repeatedValuesShareTheirInstance() throws IOException {
            List<Written> rows = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                boolean isNull = i % 3 == 0;
                int value = 1000 + i % 4;
                rows.add(new Written(i, isNull ? null : value, isNull ? null : (long) value,
                        isNull ? null : value + 0.5F, isNull ? null : value + 0.25,
                        value, value, value + 0.5F, value + 0.25, List.of(2000L, (long) value)));
            }
            List<Written> read = writeAndRead(Written.class, Written.class, rows);

            assertEquals(rows, read);
            // Rows 1 and 5 hold the same value, out of the small Integer and Long caches
            assertSame(read.get(1).integer(), read.get(5).integer());
            assertSame(read.get(1).longValue(), read.get(5).longValue());
            assertSame(read.get(1).floatValue(), read.get(5).floatValue());
            assertSame(read.get(1).doubleValue(), read.get(5).doubleValue());
            assertSame(read.get(0).list().get(0), read.get(1).list().get(0));
            assertNotSame(read.get(1).doubleValue(), read.get(2).doubleValue());
        }

        record IntColumn(Integer value) {
        }

        record AsDouble(Double value) {
        }

        @Test
        void int32ColumnReadAsDouble() throws IOException {
            List<IntColumn> rows = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                rows.add(new IntColumn(i % 2 == 0 ? null : 1000 + i % 3));
            }
            List<AsDouble> read = writeAndRead(IntColumn.class, AsDouble.class, rows);

            for (int i = 0; i < rows.size(); i++) {
                Integer expected = rows.get(i).value();
                assertEquals(expected == null ? null : expected.doubleValue(), read.get(i).value());
            }
            // Rows 1 and 7 hold 1001
            assertSame(read.get(1).value(), read.get(7).value());
        }

        private static <W, R> List<R> writeAndRead(Class<W> writeType, Class<R> readType, List<W> rows)
                throws IOException {
            var writerTest = new ParquetWriterTest<>(writeType);
            writerTest.write(rows);
            List<R> read = new ArrayList<>();
            try (var reader = writerTest.getCarpetReader(readType)) {
                R row;
                while ((row = reader.read()) != null) {
                    read.add(row);
                }
            }
            return read;
        }
    }

}
