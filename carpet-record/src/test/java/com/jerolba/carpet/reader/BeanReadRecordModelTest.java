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

import static com.jerolba.carpet.model.FieldTypes.BIG_DECIMAL;
import static com.jerolba.carpet.model.FieldTypes.BOOLEAN;
import static com.jerolba.carpet.model.FieldTypes.BYTE;
import static com.jerolba.carpet.model.FieldTypes.DOUBLE;
import static com.jerolba.carpet.model.FieldTypes.ENUM;
import static com.jerolba.carpet.model.FieldTypes.FLOAT;
import static com.jerolba.carpet.model.FieldTypes.INSTANT;
import static com.jerolba.carpet.model.FieldTypes.INTEGER;
import static com.jerolba.carpet.model.FieldTypes.LIST;
import static com.jerolba.carpet.model.FieldTypes.LOCAL_DATE;
import static com.jerolba.carpet.model.FieldTypes.LOCAL_DATE_TIME;
import static com.jerolba.carpet.model.FieldTypes.LOCAL_TIME;
import static com.jerolba.carpet.model.FieldTypes.LONG;
import static com.jerolba.carpet.model.FieldTypes.MAP;
import static com.jerolba.carpet.model.FieldTypes.SET;
import static com.jerolba.carpet.model.FieldTypes.SHORT;
import static com.jerolba.carpet.model.FieldTypes.STRING;
import static com.jerolba.carpet.model.FieldTypes.UUID;
import static com.jerolba.carpet.model.FieldTypes.VARIANT;
import static com.jerolba.carpet.model.FieldTypes.readRecordModel;
import static com.jerolba.carpet.model.FieldTypes.writeRecordModel;
import static java.util.Arrays.asList;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Supplier;

import org.apache.parquet.variant.Variant;
import org.apache.parquet.variant.Variant.ObjectField;
import org.apache.parquet.variant.Variant.Type;
import org.apache.parquet.variant.VariantBuilder;
import org.apache.parquet.variant.VariantObjectBuilder;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import com.jerolba.carpet.AnnotatedLevels;
import com.jerolba.carpet.CarpetReader;
import com.jerolba.carpet.CarpetWriter;
import com.jerolba.carpet.ParquetReaderTest;
import com.jerolba.carpet.ParquetWriterTest;
import com.jerolba.carpet.TimeUnit;
import com.jerolba.carpet.io.FileSystemOutputFile;
import com.jerolba.carpet.model.ReadRecordModelType;

class BeanReadRecordModelTest {

    enum Category {
        ONE, TWO, THREE
    }

    @Test
    void modelFactory() throws IOException {

        record PrimitiveClassAsRecord(byte byteValue, short shortValue, int integerValue, long longValue,
                float floatValue, double doubleValue, boolean booleanValue) {
        }

        var file = ParquetReaderTest.getTestFilePath("modelFactory");
        try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), PrimitiveClassAsRecord.class)) {
            writer.write(new PrimitiveClassAsRecord((byte) 1, (short) 10, 100, 1000L, 10000.0f, 100000.0, true));
            writer.write(new PrimitiveClassAsRecord((byte) 2, (short) 20, 200, 2000L, 20000.0f, 200000.0, false));
        }

        var carpetReader = new CarpetReader<>(new File(file), PrimitiveClass.class)
                .withReadRecordModel((clazz, schema, config) -> readRecordModel(clazz)
                        .beanType(PrimitiveClass::new)
                        .withField("byteValue", BYTE.notNull(), PrimitiveClass::setByteValue)
                        .withField("shortValue", SHORT.notNull(), PrimitiveClass::setShortValue)
                        .withField("integerValue", INTEGER.notNull(), PrimitiveClass::setIntegerValue)
                        .withField("longValue", LONG.notNull(), PrimitiveClass::setLongValue)
                        .withField("floatValue", FLOAT.notNull(), PrimitiveClass::setFloatValue)
                        .withField("doubleValue", DOUBLE.notNull(), PrimitiveClass::setDoubleValue)
                        .withField("booleanValue", BOOLEAN.notNull(), PrimitiveClass::setBooleanValue));

        var it = carpetReader.iterator();
        PrimitiveClass v1 = new PrimitiveClass();
        v1.setByteValue((byte) 1);
        v1.setShortValue((short) 10L);
        v1.setIntegerValue(100);
        v1.setLongValue(1000L);
        v1.setFloatValue(10000.0f);
        v1.setDoubleValue(100000.0);
        v1.setBooleanValue(true);
        assertEquals(v1, it.next());
    }

    @Nested
    class SimpleTypes {

        @Test
        void primitiveClass() throws IOException {

            record PrimitiveClassAsRecord(byte byteValue, short shortValue, int integerValue, long longValue,
                    float floatValue, double doubleValue, boolean booleanValue) {
            }

            var file = ParquetReaderTest.getTestFilePath("primitiveClass");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)),
                    PrimitiveClassAsRecord.class)) {
                writer.write(new PrimitiveClassAsRecord((byte) 1, (short) 10, 100, 1000L, 10000.0f, 100000.0, true));
                writer.write(new PrimitiveClassAsRecord((byte) 2, (short) 20, 200, 2000L, 20000.0f, 200000.0, false));
            }

            Supplier<PrimitiveClass> beanFactory = PrimitiveClass::new;
//            TODO: Iterator doesn't allow to reuse instance.
//            PrimitiveClass instance = new PrimitiveClass();
//            Supplier<PrimitiveClass> beanFactory2 = () -> instance;
            ReadRecordModelType<PrimitiveClass> readRecord = readRecordModel(PrimitiveClass.class)
                    .beanType(beanFactory)
                    .withField("byteValue", BYTE.notNull(), PrimitiveClass::setByteValue)
                    .withField("shortValue", SHORT.notNull(), PrimitiveClass::setShortValue)
                    .withField("integerValue", INTEGER.notNull(), PrimitiveClass::setIntegerValue)
                    .withField("longValue", LONG.notNull(), PrimitiveClass::setLongValue)
                    .withField("floatValue", FLOAT.notNull(), PrimitiveClass::setFloatValue)
                    .withField("doubleValue", DOUBLE.notNull(), PrimitiveClass::setDoubleValue)
                    .withField("booleanValue", BOOLEAN.notNull(), PrimitiveClass::setBooleanValue);

            var carpetReader = new CarpetReader<>(new File(file), PrimitiveClass.class)
                    .withReadRecordModel(readRecord);
            var it = carpetReader.iterator();
            PrimitiveClass v1 = new PrimitiveClass();
            v1.setByteValue((byte) 1);
            v1.setShortValue((short) 10L);
            v1.setIntegerValue(100);
            v1.setLongValue(1000L);
            v1.setFloatValue(10000.0f);
            v1.setDoubleValue(100000.0);
            v1.setBooleanValue(true);

            PrimitiveClass v2 = new PrimitiveClass();
            v2.setByteValue((byte) 2);
            v2.setShortValue((short) 20L);
            v2.setIntegerValue(200);
            v2.setLongValue(2000L);
            v2.setFloatValue(20000.0f);
            v2.setDoubleValue(200000.0);
            v2.setBooleanValue(false);

            assertEquals(v1, it.next());
            assertEquals(v2, it.next());
        }

        @Test
        void objectClass() throws IOException {

            record ObjectClassAsRecord(Byte byteValue, Short shortValue, Integer integerValue, Long longValue,
                    Float floatValue, Double doubleValue, Boolean booleanValue) {
            }

            var file = ParquetReaderTest.getTestFilePath("objectClass");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), ObjectClassAsRecord.class)) {
                writer.write(new ObjectClassAsRecord((byte) 1, (short) 10, 100, 1000L, 10000.0f, 100000.0, true));
                writer.write(new ObjectClassAsRecord((byte) 2, (short) 20, 200, 2000L, 20000.0f, 200000.0, false));
                writer.write(new ObjectClassAsRecord(null, null, null, null, null, null, null));
            }

            ReadRecordModelType<ObjectClass> readRecord = readRecordModel(ObjectClass.class)
                    .beanType(ObjectClass::new)
                    .withField("byteValue", BYTE, ObjectClass::setByteValue)
                    .withField("shortValue", SHORT, ObjectClass::setShortValue)
                    .withField("integerValue", INTEGER, ObjectClass::setIntegerValue)
                    .withField("longValue", LONG, ObjectClass::setLongValue)
                    .withField("floatValue", FLOAT, ObjectClass::setFloatValue)
                    .withField("doubleValue", DOUBLE, ObjectClass::setDoubleValue)
                    .withField("booleanValue", BOOLEAN, ObjectClass::setBooleanValue);

            var carpetReader = new CarpetReader<>(new File(file), ObjectClass.class)
                    .withReadRecordModel(readRecord);
            var it = carpetReader.iterator();
            ObjectClass v1 = new ObjectClass();
            v1.setByteValue((byte) 1);
            v1.setShortValue((short) 10L);
            v1.setIntegerValue(100);
            v1.setLongValue(1000L);
            v1.setFloatValue(10000.0f);
            v1.setDoubleValue(100000.0);
            v1.setBooleanValue(true);

            ObjectClass v2 = new ObjectClass();
            v2.setByteValue((byte) 2);
            v2.setShortValue((short) 20L);
            v2.setIntegerValue(200);
            v2.setLongValue(2000L);
            v2.setFloatValue(20000.0f);
            v2.setDoubleValue(200000.0);
            v2.setBooleanValue(false);

            ObjectClass v3 = new ObjectClass();
            v3.setByteValue(null);
            v3.setShortValue(null);
            v3.setIntegerValue(null);
            v3.setLongValue(null);
            v3.setFloatValue(null);
            v3.setDoubleValue(null);
            v3.setBooleanValue(null);

            assertEquals(v1, it.next());
            assertEquals(v2, it.next());
            assertEquals(v3, it.next());
        }

        @Test
        void nonBasicClass() throws IOException {

            record NonBasicClassAsRecord(String stringValue, Category enumValue, UUID uuidValue,
                    BigDecimal bigDecimalValue, LocalDate localDateValue, LocalTime localTimeValue,
                    LocalDateTime localDateTimeValue, Instant instantValue) {
            }

            var file = ParquetReaderTest.getTestFilePath("nonBasicClass");
            UUID uuid1 = java.util.UUID.randomUUID();
            UUID uuid2 = java.util.UUID.randomUUID();
            Instant now = Instant.now();

            try (var writer = new CarpetWriter.Builder<>(new FileSystemOutputFile(new File(file)),
                    NonBasicClassAsRecord.class)
                            .withDefaultDecimal(20, 3)
                            .withDefaultTimeUnit(TimeUnit.NANOS)
                            .build()) {
                writer.write(new NonBasicClassAsRecord("foo", Category.ONE, uuid1, new BigDecimal("1.0"),
                        LocalDate.of(2024, 8, 20), LocalTime.of(16, 4, 23, 202000000),
                        LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000),
                        now));
                writer.write(new NonBasicClassAsRecord("bar", Category.TWO, uuid2, new BigDecimal("2.0"),
                        LocalDate.of(2025, 9, 21), LocalTime.of(17, 5, 24, 203000000),
                        LocalDateTime.of(2025, 9, 21, 17, 5, 24, 203000000),
                        now));
                writer.write(new NonBasicClassAsRecord(null, null, null, null, null, null, null, null));
            }

            ReadRecordModelType<NonBasicClass> readRecord = readRecordModel(NonBasicClass.class)
                    .beanType(NonBasicClass::new)
                    .withField("stringValue", STRING, NonBasicClass::setStringValue)
                    .withField("enumValue", ENUM.ofType(Category.class), NonBasicClass::setEnumValue)
                    .withField("uuidValue", UUID, NonBasicClass::setUuidValue)
                    .withField("bigDecimalValue", BIG_DECIMAL, NonBasicClass::setBigDecimalValue)
                    .withField("localDateValue", LOCAL_DATE, NonBasicClass::setLocalDateValue)
                    .withField("localTimeValue", LOCAL_TIME, NonBasicClass::setLocalTimeValue)
                    .withField("localDateTimeValue", LOCAL_DATE_TIME, NonBasicClass::setLocalDateTimeValue)
                    .withField("instantValue", INSTANT, NonBasicClass::setInstantValue);

            var carpetReader = new CarpetReader<>(new File(file), NonBasicClass.class)
                    .withReadRecordModel(readRecord);
            var it = carpetReader.iterator();

            NonBasicClass v1 = new NonBasicClass();
            v1.setStringValue("foo");
            v1.setEnumValue(Category.ONE);
            v1.setUuidValue(uuid1);
            v1.setBigDecimalValue(new BigDecimal("1.000"));
            v1.setLocalDateValue(LocalDate.of(2024, 8, 20));
            v1.setLocalTimeValue(LocalTime.of(16, 4, 23, 202000000));
            v1.setLocalDateTimeValue(LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000));
            v1.setInstantValue(now);

            NonBasicClass v2 = new NonBasicClass();
            v2.setStringValue("bar");
            v2.setEnumValue(Category.TWO);
            v2.setUuidValue(uuid2);
            v2.setBigDecimalValue(new BigDecimal("2.000"));
            v2.setLocalDateValue(LocalDate.of(2025, 9, 21));
            v2.setLocalTimeValue(LocalTime.of(17, 5, 24, 203000000));
            v2.setLocalDateTimeValue(LocalDateTime.of(2025, 9, 21, 17, 5, 24, 203000000));
            v2.setInstantValue(now);

            NonBasicClass v3 = new NonBasicClass();
            v3.setStringValue(null);
            v3.setEnumValue(null);
            v3.setUuidValue(null);
            v3.setBigDecimalValue(null);
            v3.setLocalDateValue(null);
            v3.setLocalTimeValue(null);
            v3.setLocalDateTimeValue(null);
            v3.setInstantValue(null);

            assertEquals(v1, it.next());
            assertEquals(v2, it.next());
            assertEquals(v3, it.next());
        }

    }

    @Nested
    class SimpleListTypes {

        UUID uuid1 = java.util.UUID.randomUUID();
        UUID uuid2 = java.util.UUID.randomUUID();
        UUID uuid3 = java.util.UUID.randomUUID();
        Instant now = Instant.now();
        Instant tomorrow = now.plus(1, ChronoUnit.DAYS);

        record ObjectListClassAsRecord(List<Byte> byteValue, List<Short> shortValue, List<Integer> integerValue,
                List<Long> longValue, List<Float> floatValue, List<Double> doubleValue,
                List<Boolean> booleanValue) {
        }

        ReadRecordModelType<ObjectListsClass> readRecordBasic = readRecordModel(ObjectListsClass.class)
                .beanType(ObjectListsClass::new)
                .withField("byteValue", LIST.ofType(BYTE), ObjectListsClass::setByteValue)
                .withField("shortValue", LIST.ofType(SHORT), ObjectListsClass::setShortValue)
                .withField("integerValue", SET.ofType(INTEGER).implementedBy(TreeSet.class),
                        ObjectListsClass::setIntegerValue)
                .withField("longValue", SET.ofType(LONG).implementedBy(HashSet.class), ObjectListsClass::setLongValue)
                .withField("floatValue", LIST.ofType(FLOAT), ObjectListsClass::setFloatValue)
                .withField("doubleValue", LIST.ofType(DOUBLE).implementedBy(ArrayList.class),
                        ObjectListsClass::setDoubleValue)
                .withField("booleanValue", LIST.ofType(BOOLEAN).implementedBy(LinkedList.class),
                        ObjectListsClass::setBooleanValue);

        record NonBasicListClassAsRecord(List<String> stringValue, List<Category> enumValue,
                List<UUID> uuidValue, List<BigDecimal> bigDecimalValue, List<LocalDate> localDateValue,
                List<LocalTime> localTimeValue, List<LocalDateTime> localDateTimeValue,
                List<Instant> instantValue) {
        }

        ReadRecordModelType<NonBasicListClass> readRecordObject = readRecordModel(NonBasicListClass.class)
                .beanType(NonBasicListClass::new)
                .withField("stringValue", LIST.ofType(STRING), NonBasicListClass::setStringValue)
                .withField("enumValue", LIST.ofType(ENUM.ofType(Category.class)), NonBasicListClass::setEnumValue)
                .withField("uuidValue", LIST.ofType(UUID), NonBasicListClass::setUuidValue)
                .withField("bigDecimalValue", LIST.ofType(BIG_DECIMAL), NonBasicListClass::setBigDecimalValue)
                .withField("localDateValue", LIST.ofType(LOCAL_DATE), NonBasicListClass::setLocalDateValue)
                .withField("localTimeValue", LIST.ofType(LOCAL_TIME), NonBasicListClass::setLocalTimeValue)
                .withField("localDateTimeValue", LIST.ofType(LOCAL_DATE_TIME), NonBasicListClass::setLocalDateTimeValue)
                .withField("instantValue", LIST.ofType(INSTANT), NonBasicListClass::setInstantValue);

        @Nested
        class ThreeLevelList {

            @Test
            void objectListsClass() throws IOException {
                var file = ParquetReaderTest.getTestFilePath("objectListsClass");
                try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)),
                        ObjectListClassAsRecord.class)) {
                    writer.write(
                            new ObjectListClassAsRecord(List.of((byte) 1, (byte) 3), List.of((short) 10, (short) 30),
                                    List.of(100, 300), List.of(1000L, 3000L), List.of(10000.0f, 30000.0f),
                                    List.of(100000.0, 300000.0),
                                    List.of(true, false)));
                    writer.write(
                            new ObjectListClassAsRecord(asList((byte) 2, null), asList((short) 20, null),
                                    asList(200, 400), asList(2000L, null), asList(20000.0f, null),
                                    asList(200000.0, null), asList(false, null)));
                    writer.write(new ObjectListClassAsRecord(List.of(), List.of(), List.of(), List.of(), List.of(),
                            List.of(), List.of()));
                    writer.write(new ObjectListClassAsRecord(null, null, null, null, null, null, null));
                }

                var carpetReader = new CarpetReader<>(new File(file), ObjectListsClass.class)
                        .withReadRecordModel(readRecordBasic);
                var it = carpetReader.iterator();
                ObjectListsClass v1 = new ObjectListsClass();
                v1.setByteValue(List.of((byte) 1, (byte) 3));
                v1.setShortValue(List.of((short) 10, (short) 30));
                v1.setIntegerValue(Set.of(100, 300));
                v1.setLongValue(Set.of(1000L, 3000L));
                v1.setFloatValue(List.of(10000.0f, 30000.0f));
                v1.setDoubleValue(List.of(100000.0, 300000.0));
                v1.setBooleanValue(List.of(true, false));

                ObjectListsClass v2 = new ObjectListsClass();
                v2.setByteValue(asList((byte) 2, null));
                v2.setShortValue(asList((short) 20, null));
                var setInt = new HashSet<Integer>();
                setInt.add(200);
                setInt.add(400);
                v2.setIntegerValue(setInt);
                var setLong = new HashSet<Long>();
                setLong.add(2000L);
                setLong.add(null);
                v2.setLongValue(setLong);
                v2.setFloatValue(asList(20000.0f, null));
                v2.setDoubleValue(asList(200000.0, null));
                v2.setBooleanValue(asList(false, null));

                ObjectListsClass v3 = new ObjectListsClass();
                v3.setByteValue(List.of());
                v3.setShortValue(List.of());
                v3.setIntegerValue(Set.of());
                v3.setLongValue(Set.of());
                v3.setFloatValue(List.of());
                v3.setDoubleValue(List.of());
                v3.setBooleanValue(List.of());

                ObjectListsClass v4 = new ObjectListsClass();
                v4.setByteValue(null);
                v4.setShortValue(null);
                v4.setIntegerValue(null);
                v4.setLongValue(null);
                v4.setFloatValue(null);
                v4.setDoubleValue(null);
                v4.setBooleanValue(null);

                ObjectListsClass first = it.next();
                assertEquals(v1, first);
                assertEquals(v2, it.next());
                assertEquals(v3, it.next());
                assertEquals(v4, it.next());

                assertTrue(first.getDoubleValue() instanceof ArrayList<?>);
                assertTrue(first.getBooleanValue() instanceof LinkedList<?>);
                assertTrue(first.getIntegerValue() instanceof TreeSet<?>);
                assertTrue(first.getLongValue() instanceof HashSet<?>);
            }

            @Test
            void nonBasicListClass() throws IOException {
                var file = ParquetReaderTest.getTestFilePath("nonBasicListClass");
                try (var writer = new CarpetWriter.Builder<>(new FileSystemOutputFile(new File(file)),
                        NonBasicListClassAsRecord.class)
                                .withDefaultDecimal(20, 3)
                                .withDefaultTimeUnit(TimeUnit.NANOS)
                                .build()) {
                    writer.write(
                            new NonBasicListClassAsRecord(
                                    List.of("foo", "off"),
                                    List.of(Category.ONE, Category.THREE),
                                    List.of(uuid1, uuid3),
                                    List.of(new BigDecimal("1.0"), new BigDecimal("3.0")),
                                    List.of(LocalDate.of(2024, 8, 20), LocalDate.of(2026, 10, 22)),
                                    List.of(LocalTime.of(16, 4, 23, 202000000), LocalTime.of(18, 6, 25, 204000000)),
                                    List.of(LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000),
                                            LocalDateTime.of(2026, 10, 22, 18, 6, 25, 204000000)),
                                    List.of(now, tomorrow)));
                    writer.write(
                            new NonBasicListClassAsRecord(
                                    asList("bar", null),
                                    asList(Category.TWO, null),
                                    asList(uuid2, null),
                                    asList(new BigDecimal("2.0"), null),
                                    asList(LocalDate.of(2025, 9, 21), null),
                                    asList(LocalTime.of(17, 5, 24, 203000000), null),
                                    asList(LocalDateTime.of(2025, 9, 21, 17, 5, 24, 203000000), null),
                                    asList(now, null)));
                    writer.write(new NonBasicListClassAsRecord(null, null, null, null, null, null, null, null));
                }

                var carpetReader = new CarpetReader<>(new File(file), NonBasicListClass.class)
                        .withReadRecordModel(readRecordObject);
                var it = carpetReader.iterator();

                NonBasicListClass v1 = new NonBasicListClass();
                v1.setStringValue(List.of("foo", "off"));
                v1.setEnumValue(List.of(Category.ONE, Category.THREE));
                v1.setUuidValue(List.of(uuid1, uuid3));
                v1.setBigDecimalValue(List.of(new BigDecimal("1.000"), new BigDecimal("3.000")));
                v1.setLocalDateValue(List.of(LocalDate.of(2024, 8, 20), LocalDate.of(2026, 10, 22)));
                v1.setLocalTimeValue(List.of(LocalTime.of(16, 4, 23, 202000000), LocalTime.of(18, 6, 25, 204000000)));
                v1.setLocalDateTimeValue(List.of(LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000),
                        LocalDateTime.of(2026, 10, 22, 18, 6, 25, 204000000)));
                v1.setInstantValue(List.of(now, tomorrow));

                NonBasicListClass v2 = new NonBasicListClass();
                v2.setStringValue(asList("bar", null));
                v2.setEnumValue(asList(Category.TWO, null));
                v2.setUuidValue(asList(uuid2, null));
                v2.setBigDecimalValue(asList(new BigDecimal("2.000"), null));
                v2.setLocalDateValue(asList(LocalDate.of(2025, 9, 21), null));
                v2.setLocalTimeValue(asList(LocalTime.of(17, 5, 24, 203000000), null));
                v2.setLocalDateTimeValue(asList(LocalDateTime.of(2025, 9, 21, 17, 5, 24, 203000000), null));
                v2.setInstantValue(asList(now, null));

                NonBasicListClass v3 = new NonBasicListClass();
                v3.setStringValue(null);
                v3.setEnumValue(null);
                v3.setUuidValue(null);
                v3.setBigDecimalValue(null);
                v3.setLocalDateValue(null);
                v3.setLocalTimeValue(null);
                v3.setLocalDateTimeValue(null);
                v3.setInstantValue(null);

                assertEquals(v1, it.next());
                assertEquals(v2, it.next());
                assertEquals(v3, it.next());
            }

        }

        @Nested
        class TwoLevelList {

            @Test
            void objectListsClass() throws IOException {

                var file = ParquetReaderTest.getTestFilePath("objectListsClass");
                try (var writer = new CarpetWriter.Builder<>(new FileSystemOutputFile(new File(file)),
                        ObjectListClassAsRecord.class)
                                .withLevelStructure(AnnotatedLevels.TWO)
                                .build()) {
                    writer.write(
                            new ObjectListClassAsRecord(List.of((byte) 1, (byte) 3), List.of((short) 10, (short) 30),
                                    List.of(100, 300), List.of(1000L, 3000L), List.of(10000.0f, 30000.0f),
                                    List.of(100000.0, 300000.0),
                                    List.of(true, false)));
                    // 2-Level list doesn't support null values
                    writer.write(
                            new ObjectListClassAsRecord(List.of((byte) 2), List.of((short) 20),
                                    List.of(200), List.of(2000L), List.of(20000.0f),
                                    List.of(200000.0), List.of(false)));
                    writer.write(new ObjectListClassAsRecord(List.of(), List.of(), List.of(), List.of(), List.of(),
                            List.of(), List.of()));
                    writer.write(new ObjectListClassAsRecord(null, null, null, null, null, null, null));
                }

                var carpetReader = new CarpetReader<>(new File(file), ObjectListsClass.class)
                        .withReadRecordModel(readRecordBasic);
                var it = carpetReader.iterator();
                ObjectListsClass v1 = new ObjectListsClass();
                v1.setByteValue(List.of((byte) 1, (byte) 3));
                v1.setShortValue(List.of((short) 10, (short) 30));
                v1.setIntegerValue(Set.of(100, 300));
                v1.setLongValue(Set.of(1000L, 3000L));
                v1.setFloatValue(List.of(10000.0f, 30000.0f));
                v1.setDoubleValue(List.of(100000.0, 300000.0));
                v1.setBooleanValue(List.of(true, false));

                ObjectListsClass v2 = new ObjectListsClass();
                v2.setByteValue(List.of((byte) 2));
                v2.setShortValue(List.of((short) 20));
                v2.setIntegerValue(Set.of(200));
                v2.setLongValue(Set.of(2000L));
                v2.setFloatValue(List.of(20000.0f));
                v2.setDoubleValue(List.of(200000.0));
                v2.setBooleanValue(List.of(false));

                ObjectListsClass v3 = new ObjectListsClass();
                v3.setByteValue(List.of());
                v3.setShortValue(List.of());
                v3.setIntegerValue(Set.of());
                v3.setLongValue(Set.of());
                v3.setFloatValue(List.of());
                v3.setDoubleValue(List.of());
                v3.setBooleanValue(List.of());

                ObjectListsClass v4 = new ObjectListsClass();
                v4.setByteValue(null);
                v4.setShortValue(null);
                v4.setIntegerValue(null);
                v4.setLongValue(null);
                v4.setFloatValue(null);
                v4.setDoubleValue(null);
                v4.setBooleanValue(null);

                assertEquals(v1, it.next());
                assertEquals(v2, it.next());
                assertEquals(v3, it.next());
                assertEquals(v4, it.next());
            }

            @Test
            void nonBasicListClass() throws IOException {
                var file = ParquetReaderTest.getTestFilePath("nonBasicListClass");

                try (var writer = new CarpetWriter.Builder<>(new FileSystemOutputFile(new File(file)),
                        NonBasicListClassAsRecord.class)
                                .withDefaultDecimal(20, 3)
                                .withDefaultTimeUnit(TimeUnit.NANOS)
                                .build()) {
                    writer.write(
                            new NonBasicListClassAsRecord(
                                    List.of("foo", "off"),
                                    List.of(Category.ONE, Category.THREE),
                                    List.of(uuid1, uuid3),
                                    List.of(new BigDecimal("1.0"), new BigDecimal("3.0")),
                                    List.of(LocalDate.of(2024, 8, 20), LocalDate.of(2026, 10, 22)),
                                    List.of(LocalTime.of(16, 4, 23, 202000000), LocalTime.of(18, 6, 25, 204000000)),
                                    List.of(LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000),
                                            LocalDateTime.of(2026, 10, 22, 18, 6, 25, 204000000)),
                                    List.of(now, tomorrow)));
                    writer.write(
                            new NonBasicListClassAsRecord(
                                    asList("bar", null),
                                    asList(Category.TWO, null),
                                    asList(uuid2, null),
                                    asList(new BigDecimal("2.0"), null),
                                    asList(LocalDate.of(2025, 9, 21), null),
                                    asList(LocalTime.of(17, 5, 24, 203000000), null),
                                    asList(LocalDateTime.of(2025, 9, 21, 17, 5, 24, 203000000), null),
                                    asList(now, null)));
                    writer.write(new NonBasicListClassAsRecord(null, null, null, null, null, null, null, null));
                }

                var carpetReader = new CarpetReader<>(new File(file), NonBasicListClass.class)
                        .withReadRecordModel(readRecordObject);
                var it = carpetReader.iterator();

                NonBasicListClass v1 = new NonBasicListClass();
                v1.setStringValue(List.of("foo", "off"));
                v1.setEnumValue(List.of(Category.ONE, Category.THREE));
                v1.setUuidValue(List.of(uuid1, uuid3));
                v1.setBigDecimalValue(List.of(new BigDecimal("1.000"), new BigDecimal("3.000")));
                v1.setLocalDateValue(List.of(LocalDate.of(2024, 8, 20), LocalDate.of(2026, 10, 22)));
                v1.setLocalTimeValue(List.of(LocalTime.of(16, 4, 23, 202000000), LocalTime.of(18, 6, 25, 204000000)));
                v1.setLocalDateTimeValue(List.of(LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000),
                        LocalDateTime.of(2026, 10, 22, 18, 6, 25, 204000000)));
                v1.setInstantValue(List.of(now, tomorrow));

                NonBasicListClass v2 = new NonBasicListClass();
                v2.setStringValue(asList("bar", null));
                v2.setEnumValue(asList(Category.TWO, null));
                v2.setUuidValue(asList(uuid2, null));
                v2.setBigDecimalValue(asList(new BigDecimal("2.000"), null));
                v2.setLocalDateValue(asList(LocalDate.of(2025, 9, 21), null));
                v2.setLocalTimeValue(asList(LocalTime.of(17, 5, 24, 203000000), null));
                v2.setLocalDateTimeValue(asList(LocalDateTime.of(2025, 9, 21, 17, 5, 24, 203000000), null));
                v2.setInstantValue(asList(now, null));

                NonBasicListClass v3 = new NonBasicListClass();
                v3.setStringValue(null);
                v3.setEnumValue(null);
                v3.setUuidValue(null);
                v3.setBigDecimalValue(null);
                v3.setLocalDateValue(null);
                v3.setLocalTimeValue(null);
                v3.setLocalDateTimeValue(null);
                v3.setInstantValue(null);

                assertEquals(v1, it.next());
                assertEquals(v2, it.next());
                assertEquals(v3, it.next());
            }

        }

        @Nested
        class OneLevelList {

            @Test
            void objectListsClass() throws IOException {
                var writerTest = new ParquetWriterTest<>(ObjectListClassAsRecord.class)
                        .withLevel(AnnotatedLevels.ONE);
                writerTest.write(
                        new ObjectListClassAsRecord(List.of((byte) 1, (byte) 3), List.of((short) 10, (short) 30),
                                List.of(100, 300), List.of(1000L, 3000L), List.of(10000.0f, 30000.0f),
                                List.of(100000.0, 300000.0), List.of(true, false)),
                        new ObjectListClassAsRecord(List.of((byte) 2), List.of((short) 20), List.of(200),
                                List.of(2000L), List.of(20000.0f), List.of(200000.0), List.of(false)),
                        new ObjectListClassAsRecord(null, null, null, null, null, null, null));

                var it = new CarpetReader<>(writerTest.getTestFile(), ObjectListsClass.class)
                        .withReadRecordModel(readRecordBasic)
                        .iterator();

                ObjectListsClass v1 = new ObjectListsClass();
                v1.setByteValue(List.of((byte) 1, (byte) 3));
                v1.setShortValue(List.of((short) 10, (short) 30));
                v1.setIntegerValue(Set.of(100, 300));
                v1.setLongValue(Set.of(1000L, 3000L));
                v1.setFloatValue(List.of(10000.0f, 30000.0f));
                v1.setDoubleValue(List.of(100000.0, 300000.0));
                v1.setBooleanValue(List.of(true, false));

                ObjectListsClass v2 = new ObjectListsClass();
                v2.setByteValue(List.of((byte) 2));
                v2.setShortValue(List.of((short) 20));
                v2.setIntegerValue(Set.of(200));
                v2.setLongValue(Set.of(2000L));
                v2.setFloatValue(List.of(20000.0f));
                v2.setDoubleValue(List.of(200000.0));
                v2.setBooleanValue(List.of(false));

                ObjectListsClass first = it.next();
                assertEquals(v1, first);
                assertEquals(v2, it.next());
                assertEquals(new ObjectListsClass(), it.next());

                assertTrue(first.getDoubleValue() instanceof ArrayList<?>);
                assertTrue(first.getBooleanValue() instanceof LinkedList<?>);
                assertTrue(first.getIntegerValue() instanceof TreeSet<?>);
                assertTrue(first.getLongValue() instanceof HashSet<?>);
            }

            @Test
            void nonBasicListClass() throws IOException {
                var writerTest = new ParquetWriterTest<>(NonBasicListClassAsRecord.class)
                        .withLevel(AnnotatedLevels.ONE)
                        .withDecimalConfig(20, 3)
                        .withTimeUnit(TimeUnit.NANOS);
                writerTest.write(
                        new NonBasicListClassAsRecord(
                                List.of("foo", "off"),
                                List.of(Category.ONE, Category.THREE),
                                List.of(uuid1, uuid3),
                                List.of(new BigDecimal("1.000"), new BigDecimal("3.000")),
                                List.of(LocalDate.of(2024, 8, 20), LocalDate.of(2026, 10, 22)),
                                List.of(LocalTime.of(16, 4, 23, 202000000), LocalTime.of(18, 6, 25, 204000000)),
                                List.of(LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000),
                                        LocalDateTime.of(2026, 10, 22, 18, 6, 25, 204000000)),
                                List.of(now, tomorrow)));

                var it = new CarpetReader<>(writerTest.getTestFile(), NonBasicListClass.class)
                        .withReadRecordModel(readRecordObject)
                        .iterator();

                NonBasicListClass v1 = new NonBasicListClass();
                v1.setStringValue(List.of("foo", "off"));
                v1.setEnumValue(List.of(Category.ONE, Category.THREE));
                v1.setUuidValue(List.of(uuid1, uuid3));
                v1.setBigDecimalValue(List.of(new BigDecimal("1.000"), new BigDecimal("3.000")));
                v1.setLocalDateValue(List.of(LocalDate.of(2024, 8, 20), LocalDate.of(2026, 10, 22)));
                v1.setLocalTimeValue(
                        List.of(LocalTime.of(16, 4, 23, 202000000), LocalTime.of(18, 6, 25, 204000000)));
                v1.setLocalDateTimeValue(List.of(LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000),
                        LocalDateTime.of(2026, 10, 22, 18, 6, 25, 204000000)));
                v1.setInstantValue(List.of(now, tomorrow));

                assertEquals(v1, it.next());
            }

            @Test
            void listOfBeans() throws IOException {
                record ChildrenAsRecord(String id, List<ChildObjectAsRecord> children, String other) {
                }
                class Children {
                    String id;
                    List<ChildObjectClass> children;
                    String other;
                }

                var writerTest = new ParquetWriterTest<>(ChildrenAsRecord.class).withLevel(AnnotatedLevels.ONE);
                writerTest.write(
                        new ChildrenAsRecord("1", List.of(new ChildObjectAsRecord("A", "B"),
                                new ChildObjectAsRecord("C", "D")), "x"),
                        new ChildrenAsRecord("2", List.of(new ChildObjectAsRecord("E", "F")), "y"),
                        new ChildrenAsRecord("3", null, "z"));

                var readChildren = readRecordModel(Children.class)
                        .beanType(Children::new)
                        .withField("id", STRING, (Children c, String v) -> c.id = v)
                        .withField("children", LIST.ofType(readChild),
                                (Children c, List<ChildObjectClass> v) -> c.children = v)
                        .withField("other", STRING, (Children c, String v) -> c.other = v);

                var it = new CarpetReader<>(writerTest.getTestFile(), Children.class)
                        .withReadRecordModel(readChildren)
                        .iterator();

                var first = it.next();
                assertEquals("1", first.id);
                assertEquals(List.of(child("A", "B"), child("C", "D")), first.children);
                assertEquals("x", first.other);

                var second = it.next();
                assertEquals("2", second.id);
                assertEquals(List.of(child("E", "F")), second.children);
                assertEquals("y", second.other);

                var third = it.next();
                assertEquals("3", third.id);
                assertNull(third.children);
                assertEquals("z", third.other);
            }

            private static ChildObjectClass child(String id, String code) {
                var child = new ChildObjectClass();
                child.setId(id);
                child.setCode(code);
                return child;
            }

        }
    }

    record ChildObjectAsRecord(String id, String code) {
    }

    ReadRecordModelType<ChildObjectClass> readChild = readRecordModel(ChildObjectClass.class)
            .beanType(ChildObjectClass::new)
            .withField("id", STRING, ChildObjectClass::setId)
            .withField("code", STRING, ChildObjectClass::setCode);

    @Nested
    class NestedElementsTypes {

        record NestedElementsAsRecord(String id, ChildObjectAsRecord nestedRecord, List<ChildObjectAsRecord> listRecord,
                List<List<ChildObjectAsRecord>> nestedListRecord,
                List<List<List<ChildObjectAsRecord>>> renestedListRecord) {
        }

        ReadRecordModelType<NestedElementsClass> readNestedElements = readRecordModel(NestedElementsClass.class)
                .beanType(NestedElementsClass::new)
                .withField("id", STRING, NestedElementsClass::setId)
                .withField("nestedRecord", readChild, NestedElementsClass::setNestedRecord)
                .withField("listRecord", LIST.ofType(readChild), NestedElementsClass::setListRecord)
                .withField("nestedListRecord", LIST.ofType(LIST.ofType(readChild)),
                        NestedElementsClass::setNestedListRecord)
                .withField("renestedListRecord", LIST.ofType(LIST.ofType(LIST.ofType(readChild))),
                        NestedElementsClass::setRenestedListRecord);

        @Test
        void nestedElementsThreeLevels() throws IOException {

            var file = ParquetReaderTest.getTestFilePath("nestedElementsThreeLevels");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)),
                    NestedElementsAsRecord.class)) {
                writer.write(new NestedElementsAsRecord("1",
                        new ChildObjectAsRecord("AB", "AC"),
                        List.of(new ChildObjectAsRecord("BC", "BD")),
                        List.of(List.of(new ChildObjectAsRecord("CD", "CE"))),
                        List.of(List.of(List.of(new ChildObjectAsRecord("DE", "DF"))))));
                writer.write(new NestedElementsAsRecord("2",
                        new ChildObjectAsRecord("DE", "DF"),
                        List.of(new ChildObjectAsRecord("CD", "CE")),
                        List.of(List.of(new ChildObjectAsRecord("BC", "BD"))),
                        List.of(List.of(List.of(new ChildObjectAsRecord("AB", "AC"))))));
                writer.write(new NestedElementsAsRecord("3",
                        null,
                        asList(new ChildObjectAsRecord("AB", "AC"), null),
                        asList(asList(new ChildObjectAsRecord("BC", "BD"), null)),
                        asList(asList(asList(new ChildObjectAsRecord("CD", "CE"), null)))));
                writer.write(new NestedElementsAsRecord("4",
                        null,
                        List.of(),
                        List.of(List.of()),
                        List.of(List.of(List.of()))));
            }

            var carpetReader = new CarpetReader<>(new File(file), NestedElementsClass.class)
                    .withReadRecordModel(readNestedElements);
            var it = carpetReader.iterator();

            ChildObjectClass child1 = new ChildObjectClass();
            child1.setId("AB");
            child1.setCode("AC");
            ChildObjectClass child2 = new ChildObjectClass();
            child2.setId("BC");
            child2.setCode("BD");
            ChildObjectClass child3 = new ChildObjectClass();
            child3.setId("CD");
            child3.setCode("CE");
            ChildObjectClass child4 = new ChildObjectClass();
            child4.setId("DE");
            child4.setCode("DF");

            NestedElementsClass v1 = new NestedElementsClass();
            v1.setId("1");
            v1.setNestedRecord(child1);
            v1.setListRecord(List.of(child2));
            v1.setNestedListRecord(List.of(List.of(child3)));
            v1.setRenestedListRecord(List.of(List.of(List.of(child4))));

            NestedElementsClass v2 = new NestedElementsClass();
            v2.setId("2");
            v2.setNestedRecord(child4);
            v2.setListRecord(List.of(child3));
            v2.setNestedListRecord(List.of(List.of(child2)));
            v2.setRenestedListRecord(List.of(List.of(List.of(child1))));

            NestedElementsClass v3 = new NestedElementsClass();
            v3.setId("3");
            v3.setNestedRecord(null);
            v3.setListRecord(asList(child1, null));
            v3.setNestedListRecord(asList(asList(child2, null)));
            v3.setRenestedListRecord(asList(asList(asList(child3, null))));

            NestedElementsClass v4 = new NestedElementsClass();
            v4.setId("4");
            v4.setNestedRecord(null);
            v4.setListRecord(List.of());
            v4.setNestedListRecord(List.of(List.of()));
            v4.setRenestedListRecord(List.of(List.of(List.of())));

            assertEquals(v1, it.next());
            assertEquals(v2, it.next());
            assertEquals(v3, it.next());
            assertEquals(v4, it.next());
        }

        @Test
        void nestedElementsTwoLevels() throws IOException {
            var file = ParquetReaderTest.getTestFilePath("nestedElementsTwoLevels");
            try (var writer = new CarpetWriter.Builder<>(new FileSystemOutputFile(new File(file)),
                    NestedElementsAsRecord.class)
                            .withLevelStructure(AnnotatedLevels.TWO)
                            .build()) {
                writer.write(new NestedElementsAsRecord("1",
                        new ChildObjectAsRecord("AB", "AC"),
                        List.of(new ChildObjectAsRecord("BC", "BD")),
                        List.of(List.of(new ChildObjectAsRecord("CD", "CE"))),
                        List.of(List.of(List.of(new ChildObjectAsRecord("DE", "DF"))))));
                writer.write(new NestedElementsAsRecord("2",
                        new ChildObjectAsRecord("DE", "DF"),
                        List.of(new ChildObjectAsRecord("CD", "CE")),
                        List.of(List.of(new ChildObjectAsRecord("BC", "BD"))),
                        List.of(List.of(List.of(new ChildObjectAsRecord("AB", "AC"))))));
                writer.write(new NestedElementsAsRecord("3",
                        null,
                        asList(new ChildObjectAsRecord("AB", "AC")),
                        asList(asList(new ChildObjectAsRecord("BC", "BD"))),
                        asList(asList(asList(new ChildObjectAsRecord("CD", "CE"))))));
                writer.write(new NestedElementsAsRecord("4",
                        null,
                        List.of(),
                        List.of(List.of()),
                        List.of(List.of(List.of()))));
            }

            var carpetReader = new CarpetReader<>(new File(file), NestedElementsClass.class)
                    .withReadRecordModel(readNestedElements);
            var it = carpetReader.iterator();

            ChildObjectClass child1 = new ChildObjectClass();
            child1.setId("AB");
            child1.setCode("AC");
            ChildObjectClass child2 = new ChildObjectClass();
            child2.setId("BC");
            child2.setCode("BD");
            ChildObjectClass child3 = new ChildObjectClass();
            child3.setId("CD");
            child3.setCode("CE");
            ChildObjectClass child4 = new ChildObjectClass();
            child4.setId("DE");
            child4.setCode("DF");

            NestedElementsClass v1 = new NestedElementsClass();
            v1.setId("1");
            v1.setNestedRecord(child1);
            v1.setListRecord(List.of(child2));
            v1.setNestedListRecord(List.of(List.of(child3)));
            v1.setRenestedListRecord(List.of(List.of(List.of(child4))));

            NestedElementsClass v2 = new NestedElementsClass();
            v2.setId("2");
            v2.setNestedRecord(child4);
            v2.setListRecord(List.of(child3));
            v2.setNestedListRecord(List.of(List.of(child2)));
            v2.setRenestedListRecord(List.of(List.of(List.of(child1))));

            NestedElementsClass v3 = new NestedElementsClass();
            v3.setId("3");
            v3.setNestedRecord(null);
            v3.setListRecord(asList(child1));
            v3.setNestedListRecord(asList(asList(child2)));
            v3.setRenestedListRecord(asList(asList(asList(child3))));

            NestedElementsClass v4 = new NestedElementsClass();
            v4.setId("4");
            v4.setNestedRecord(null);
            v4.setListRecord(List.of());
            v4.setNestedListRecord(List.of(List.of()));
            v4.setRenestedListRecord(List.of(List.of(List.of())));

            assertEquals(v1, it.next());
            assertEquals(v2, it.next());
            assertEquals(v3, it.next());
            assertEquals(v4, it.next());
        }
    }

    @Nested
    class MapElementsTypes {

        record MapElementsAsRecord(Map<String, String> simpleMap,
                Map<String, ChildObjectAsRecord> mapOfRecord,
                Map<String, Map<String, Integer>> nestedMap,
                Map<String, Map<String, Map<String, Integer>>> reNestedMap,
                Map<String, List<String>> mapOfLists,
                List<Map<String, Long>> listOfMaps) {
        }

        ReadRecordModelType<MapElementsClass> readMapElements = readRecordModel(MapElementsClass.class)
                .beanType(MapElementsClass::new)
                .withField("simpleMap", MAP.ofTypes(STRING, STRING), MapElementsClass::setSimpleMap)
                .withField("mapOfRecord", MAP.ofTypes(STRING, readChild), MapElementsClass::setMapOfRecord)
                .withField("nestedMap", MAP.ofTypes(STRING, MAP.ofTypes(STRING, INTEGER)),
                        MapElementsClass::setNestedMap)
                .withField("reNestedMap", MAP.ofTypes(STRING, MAP.ofTypes(STRING, MAP.ofTypes(STRING, INTEGER))),
                        MapElementsClass::setReNestedMap)
                .withField("mapOfLists", MAP.ofTypes(STRING, LIST.ofType(STRING)), MapElementsClass::setMapOfLists)
                .withField("listOfMaps", LIST.ofType(MAP.ofTypes(STRING, LONG)), MapElementsClass::setListOfMaps);

        @Test
        void mapElementsClass() throws IOException {
            var file = ParquetReaderTest.getTestFilePath("mapElementsClass");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)),
                    MapElementsAsRecord.class)) {
                writer.write(new MapElementsAsRecord(
                        Map.of("1", "2", "11", "12"),
                        Map.of("3", new ChildObjectAsRecord("A", "B")),
                        Map.of("4", Map.of("41", 411), "5", Map.of("51", 511)),
                        Map.of("6", Map.of("61", Map.of("612", 612)), "7", Map.of("71", Map.of("712", 712))),
                        Map.of("8", List.of("81", "82"), "9", List.of("91", "92")),
                        List.of(Map.of("10", 10L, "11", 11L), Map.of("12", 12L, "13", 13L))));
                writer.write(new MapElementsAsRecord(
                        Map.of("100", "200"),
                        Map.of("300", new ChildObjectAsRecord("C", "D")),
                        Map.of("400", Map.of()),
                        Map.of("500", Map.of("6100", Map.of())),
                        Map.of("800", List.of()),
                        List.of(Map.of("1000", 1000L, "1100", 1100L), Map.of())));
                writer.write(new MapElementsAsRecord(
                        Map.of(),
                        Map.of(),
                        Map.of(),
                        Map.of(),
                        Map.of(),
                        List.of(Map.of())));

            }

            var carpetReader = new CarpetReader<>(new File(file), MapElementsClass.class)
                    .withReadRecordModel(readMapElements);
            var it = carpetReader.iterator();

            ChildObjectClass child1 = new ChildObjectClass();
            child1.setId("A");
            child1.setCode("B");
            ChildObjectClass child2 = new ChildObjectClass();
            child2.setId("C");
            child2.setCode("D");

            MapElementsClass v1 = new MapElementsClass();
            v1.setSimpleMap(Map.of("1", "2", "11", "12"));
            v1.setMapOfRecord(Map.of("3", child1));
            v1.setNestedMap(Map.of("4", Map.of("41", 411), "5", Map.of("51", 511)));
            v1.setReNestedMap(Map.of("6", Map.of("61", Map.of("612", 612)), "7", Map.of("71", Map.of("712", 712))));
            v1.setMapOfLists(Map.of("8", List.of("81", "82"), "9", List.of("91", "92")));
            v1.setListOfMaps(List.of(Map.of("10", 10L, "11", 11L), Map.of("12", 12L, "13", 13L)));

            MapElementsClass v2 = new MapElementsClass();
            v2.setSimpleMap(Map.of("100", "200"));
            v2.setMapOfRecord(Map.of("300", child2));
            v2.setNestedMap(Map.of("400", Map.of()));
            v2.setReNestedMap(Map.of("500", Map.of("6100", Map.of())));
            v2.setMapOfLists(Map.of("800", List.of()));
            v2.setListOfMaps(List.of(Map.of("1000", 1000L, "1100", 1100L), Map.of()));

            MapElementsClass v3 = new MapElementsClass();
            v3.setSimpleMap(Map.of());
            v3.setMapOfRecord(Map.of());
            v3.setNestedMap(Map.of());
            v3.setReNestedMap(Map.of());
            v3.setMapOfLists(Map.of());
            v3.setListOfMaps(List.of(Map.of()));

            assertEquals(v1, it.next());
            assertEquals(v2, it.next());
            assertEquals(v3, it.next());
        }

        @Test
        void canConfigureUsedMap() throws IOException {

            ReadRecordModelType<MapElementsClass> readMapElements = readRecordModel(MapElementsClass.class)
                    .beanType(MapElementsClass::new)
                    .withField("simpleMap", MAP.ofTypes(STRING, STRING).implementedBy(LinkedHashMap.class),
                            MapElementsClass::setSimpleMap)
                    .withField("mapOfRecord", MAP.ofTypes(STRING, readChild).implementedBy(LinkedHashMap.class),
                            MapElementsClass::setMapOfRecord)
                    .withField("nestedMap",
                            MAP.ofTypes(STRING, MAP.ofTypes(STRING, INTEGER).implementedBy(LinkedHashMap.class))
                                    .implementedBy(LinkedHashMap.class),
                            MapElementsClass::setNestedMap)
                    .withField("reNestedMap",
                            MAP.ofTypes(STRING,
                                    MAP.ofTypes(STRING,
                                            MAP.ofTypes(STRING, INTEGER).implementedBy(LinkedHashMap.class))
                                            .implementedBy(LinkedHashMap.class))
                                    .implementedBy(LinkedHashMap.class),
                            MapElementsClass::setReNestedMap)
                    .withField("mapOfLists",
                            MAP.ofTypes(STRING, LIST.ofType(STRING)).implementedBy(LinkedHashMap.class),
                            MapElementsClass::setMapOfLists)
                    .withField("listOfMaps", LIST.ofType(MAP.ofTypes(STRING, LONG).implementedBy(LinkedHashMap.class)),
                            MapElementsClass::setListOfMaps);

            var file = ParquetReaderTest.getTestFilePath("mapElementsClass");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)),
                    MapElementsAsRecord.class)) {
                writer.write(new MapElementsAsRecord(
                        Map.of("1", "2", "11", "12"),
                        Map.of("3", new ChildObjectAsRecord("A", "B")),
                        Map.of("4", Map.of("41", 411), "5", Map.of("51", 511)),
                        Map.of("6", Map.of("61", Map.of("612", 612)), "7", Map.of("71", Map.of("712", 712))),
                        Map.of("8", List.of("81", "82"), "9", List.of("91", "92")),
                        List.of(Map.of("10", 10L, "11", 11L), Map.of("12", 12L, "13", 13L))));

            }

            var carpetReader = new CarpetReader<>(new File(file), MapElementsClass.class)
                    .withReadRecordModel(readMapElements);
            var it = carpetReader.iterator();

            MapElementsClass maps = it.next();
            assertTrue(maps.getSimpleMap() instanceof LinkedHashMap);
            assertTrue(maps.getMapOfRecord() instanceof LinkedHashMap);
            assertTrue(maps.getNestedMap() instanceof LinkedHashMap);
            assertTrue(maps.getNestedMap().get("4") instanceof LinkedHashMap);
            assertTrue(maps.getReNestedMap() instanceof LinkedHashMap);
            assertTrue(maps.getReNestedMap().get("6") instanceof LinkedHashMap);
            assertTrue(maps.getReNestedMap().get("6").get("61") instanceof LinkedHashMap);
            assertTrue(maps.getMapOfLists() instanceof LinkedHashMap);
            assertTrue(maps.getListOfMaps().get(0) instanceof LinkedHashMap);
        }

    }

    static class PrimitiveClass {

        private byte byteValue;
        private short shortValue;
        private int integerValue;
        private long longValue;
        private float floatValue;
        private double doubleValue;
        private boolean booleanValue;

        public byte getByteValue() {
            return byteValue;
        }

        public void setByteValue(byte byteValue) {
            this.byteValue = byteValue;
        }

        public short getShortValue() {
            return shortValue;
        }

        public void setShortValue(short shortValue) {
            this.shortValue = shortValue;
        }

        public int getIntegerValue() {
            return integerValue;
        }

        public void setIntegerValue(int integerValue) {
            this.integerValue = integerValue;
        }

        public long getLongValue() {
            return longValue;
        }

        public void setLongValue(long longValue) {
            this.longValue = longValue;
        }

        public float getFloatValue() {
            return floatValue;
        }

        public void setFloatValue(float floatValue) {
            this.floatValue = floatValue;
        }

        public double getDoubleValue() {
            return doubleValue;
        }

        public void setDoubleValue(double doubleValue) {
            this.doubleValue = doubleValue;
        }

        public boolean isBooleanValue() {
            return booleanValue;
        }

        public void setBooleanValue(boolean booleanValue) {
            this.booleanValue = booleanValue;
        }

        @Override
        public int hashCode() {
            return Objects.hash(booleanValue, byteValue, doubleValue, floatValue, integerValue, longValue,
                    shortValue);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null) {
                return false;
            }
            if (getClass() != obj.getClass()) {
                return false;
            }
            PrimitiveClass other = (PrimitiveClass) obj;
            return booleanValue == other.booleanValue && byteValue == other.byteValue
                    && Double.doubleToLongBits(doubleValue) == Double.doubleToLongBits(other.doubleValue)
                    && Float.floatToIntBits(floatValue) == Float.floatToIntBits(other.floatValue)
                    && integerValue == other.integerValue && longValue == other.longValue
                    && shortValue == other.shortValue;
        }

        @Override
        public String toString() {
            return "PrimitiveClass [byteValue=" + byteValue + ", shortValue=" + shortValue + ", integerValue="
                    + integerValue + ", longValue=" + longValue + ", floatValue=" + floatValue + ", doubleValue="
                    + doubleValue + ", booleanValue=" + booleanValue + "]";
        }

    }

    static class ObjectClass {

        private Byte byteValue;
        private Short shortValue;
        private Integer integerValue;
        private Long longValue;
        private Float floatValue;
        private Double doubleValue;
        private Boolean booleanValue;

        public Byte getByteValue() {
            return byteValue;
        }

        public void setByteValue(Byte byteValue) {
            this.byteValue = byteValue;
        }

        public Short getShortValue() {
            return shortValue;
        }

        public void setShortValue(Short shortValue) {
            this.shortValue = shortValue;
        }

        public Integer getIntegerValue() {
            return integerValue;
        }

        public void setIntegerValue(Integer integerValue) {
            this.integerValue = integerValue;
        }

        public Long getLongValue() {
            return longValue;
        }

        public void setLongValue(Long longValue) {
            this.longValue = longValue;
        }

        public Float getFloatValue() {
            return floatValue;
        }

        public void setFloatValue(Float floatValue) {
            this.floatValue = floatValue;
        }

        public Double getDoubleValue() {
            return doubleValue;
        }

        public void setDoubleValue(Double doubleValue) {
            this.doubleValue = doubleValue;
        }

        public Boolean getBooleanValue() {
            return booleanValue;
        }

        public void setBooleanValue(Boolean booleanValue) {
            this.booleanValue = booleanValue;
        }

        @Override
        public int hashCode() {
            return Objects.hash(booleanValue, byteValue, doubleValue, floatValue, integerValue, longValue,
                    shortValue);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null) {
                return false;
            }
            if (getClass() != obj.getClass()) {
                return false;
            }
            ObjectClass other = (ObjectClass) obj;
            return Objects.equals(booleanValue, other.booleanValue) && Objects.equals(byteValue, other.byteValue)
                    && Objects.equals(doubleValue, other.doubleValue)
                    && Objects.equals(floatValue, other.floatValue)
                    && Objects.equals(integerValue, other.integerValue)
                    && Objects.equals(longValue, other.longValue)
                    && Objects.equals(shortValue, other.shortValue);
        }

        @Override
        public String toString() {
            return "ObjectClass [byteValue=" + byteValue + ", shortValue=" + shortValue + ", integerValue="
                    + integerValue + ", longValue=" + longValue + ", floatValue=" + floatValue + ", doubleValue="
                    + doubleValue + ", booleanValue=" + booleanValue + "]";
        }

    }

    static class NonBasicClass {

        private String stringValue;
        private Category enumValue;
        private UUID uuidValue;
        private BigDecimal bigDecimalValue;
        private LocalDate localDateValue;
        private LocalTime localTimeValue;
        private LocalDateTime localDateTimeValue;
        private Instant instantValue;

        public String getStringValue() {
            return stringValue;
        }

        public void setStringValue(String stringValue) {
            this.stringValue = stringValue;
        }

        public Category getEnumValue() {
            return enumValue;
        }

        public void setEnumValue(Category enumValue) {
            this.enumValue = enumValue;
        }

        public UUID getUuidValue() {
            return uuidValue;
        }

        public void setUuidValue(UUID uuidValue) {
            this.uuidValue = uuidValue;
        }

        public BigDecimal getBigDecimalValue() {
            return bigDecimalValue;
        }

        public void setBigDecimalValue(BigDecimal bigDecimalValue) {
            this.bigDecimalValue = bigDecimalValue;
        }

        public LocalDate getLocalDateValue() {
            return localDateValue;
        }

        public void setLocalDateValue(LocalDate localDateValue) {
            this.localDateValue = localDateValue;
        }

        public LocalTime getLocalTimeValue() {
            return localTimeValue;
        }

        public void setLocalTimeValue(LocalTime localTimeValue) {
            this.localTimeValue = localTimeValue;
        }

        public LocalDateTime getLocalDateTimeValue() {
            return localDateTimeValue;
        }

        public void setLocalDateTimeValue(LocalDateTime localDateTimeValue) {
            this.localDateTimeValue = localDateTimeValue;
        }

        public Instant getInstantValue() {
            return instantValue;
        }

        public void setInstantValue(Instant instantValue) {
            this.instantValue = instantValue;
        }

        @Override
        public int hashCode() {
            return Objects.hash(bigDecimalValue, enumValue, instantValue, localDateTimeValue, localDateValue,
                    localTimeValue, stringValue, uuidValue);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null) {
                return false;
            }
            if (getClass() != obj.getClass()) {
                return false;
            }
            NonBasicClass other = (NonBasicClass) obj;
            return Objects.equals(bigDecimalValue, other.bigDecimalValue) && enumValue == other.enumValue
                    && Objects.equals(instantValue, other.instantValue)
                    && Objects.equals(localDateTimeValue, other.localDateTimeValue)
                    && Objects.equals(localDateValue, other.localDateValue)
                    && Objects.equals(localTimeValue, other.localTimeValue)
                    && Objects.equals(stringValue, other.stringValue) && Objects.equals(uuidValue, other.uuidValue);
        }

        @Override
        public String toString() {
            return "NonBasicClass [stringValue=" + stringValue + ", enumValue=" + enumValue + ", uuidValue="
                    + uuidValue
                    + ", bigDecimalValue=" + bigDecimalValue + ", localDateValue=" + localDateValue
                    + ", localTimeValue=" + localTimeValue + ", localDateTimeValue=" + localDateTimeValue
                    + ", instantValue=" + instantValue + "]";
        }

    }

    static class ObjectListsClass {

        private List<Byte> byteValue;
        private List<Short> shortValue;
        private Set<Integer> integerValue;
        private Set<Long> longValue;
        private List<Float> floatValue;
        private List<Double> doubleValue;
        private List<Boolean> booleanValue;

        public List<Byte> getByteValue() {
            return byteValue;
        }

        public void setByteValue(List<Byte> byteValue) {
            this.byteValue = byteValue;
        }

        public List<Short> getShortValue() {
            return shortValue;
        }

        public void setShortValue(List<Short> shortValue) {
            this.shortValue = shortValue;
        }

        public Set<Integer> getIntegerValue() {
            return integerValue;
        }

        public void setIntegerValue(Set<Integer> integerValue) {
            this.integerValue = integerValue;
        }

        public Set<Long> getLongValue() {
            return longValue;
        }

        public void setLongValue(Set<Long> longValue) {
            this.longValue = longValue;
        }

        public List<Float> getFloatValue() {
            return floatValue;
        }

        public void setFloatValue(List<Float> floatValue) {
            this.floatValue = floatValue;
        }

        public List<Double> getDoubleValue() {
            return doubleValue;
        }

        public void setDoubleValue(List<Double> doubleValue) {
            this.doubleValue = doubleValue;
        }

        public List<Boolean> getBooleanValue() {
            return booleanValue;
        }

        public void setBooleanValue(List<Boolean> booleanValue) {
            this.booleanValue = booleanValue;
        }

        @Override
        public int hashCode() {
            return Objects.hash(booleanValue, byteValue, doubleValue, floatValue, integerValue, longValue,
                    shortValue);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null) {
                return false;
            }
            if (getClass() != obj.getClass()) {
                return false;
            }
            ObjectListsClass other = (ObjectListsClass) obj;
            return Objects.equals(booleanValue, other.booleanValue) && Objects.equals(byteValue, other.byteValue)
                    && Objects.equals(doubleValue, other.doubleValue)
                    && Objects.equals(floatValue, other.floatValue)
                    && Objects.equals(integerValue, other.integerValue)
                    && Objects.equals(longValue, other.longValue)
                    && Objects.equals(shortValue, other.shortValue);
        }

        @Override
        public String toString() {
            return "ObjectListsClass [byteValue=" + byteValue + ", shortValue=" + shortValue + ", integerValue="
                    + integerValue + ", longValue=" + longValue + ", floatValue=" + floatValue + ", doubleValue="
                    + doubleValue + ", booleanValue=" + booleanValue + "]";
        }

    }

    static class NonBasicListClass {

        private List<String> stringValue;
        private List<Category> enumValue;
        private List<UUID> uuidValue;
        private List<BigDecimal> bigDecimalValue;
        private List<LocalDate> localDateValue;
        private List<LocalTime> localTimeValue;
        private List<LocalDateTime> localDateTimeValue;
        private List<Instant> instantValue;

        public List<String> getStringValue() {
            return stringValue;
        }

        public void setStringValue(List<String> stringValue) {
            this.stringValue = stringValue;
        }

        public List<Category> getEnumValue() {
            return enumValue;
        }

        public void setEnumValue(List<Category> enumValue) {
            this.enumValue = enumValue;
        }

        public List<UUID> getUuidValue() {
            return uuidValue;
        }

        public void setUuidValue(List<UUID> uuidValue) {
            this.uuidValue = uuidValue;
        }

        public List<BigDecimal> getBigDecimalValue() {
            return bigDecimalValue;
        }

        public void setBigDecimalValue(List<BigDecimal> bigDecimalValue) {
            this.bigDecimalValue = bigDecimalValue;
        }

        public List<LocalDate> getLocalDateValue() {
            return localDateValue;
        }

        public void setLocalDateValue(List<LocalDate> localDateValue) {
            this.localDateValue = localDateValue;
        }

        public List<LocalTime> getLocalTimeValue() {
            return localTimeValue;
        }

        public void setLocalTimeValue(List<LocalTime> localTimeValue) {
            this.localTimeValue = localTimeValue;
        }

        public List<LocalDateTime> getLocalDateTimeValue() {
            return localDateTimeValue;
        }

        public void setLocalDateTimeValue(List<LocalDateTime> localDateTimeValue) {
            this.localDateTimeValue = localDateTimeValue;
        }

        public List<Instant> getInstantValue() {
            return instantValue;
        }

        public void setInstantValue(List<Instant> instantValue) {
            this.instantValue = instantValue;
        }

        @Override
        public int hashCode() {
            return Objects.hash(bigDecimalValue, enumValue, instantValue, localDateTimeValue, localDateValue,
                    localTimeValue, stringValue, uuidValue);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null) {
                return false;
            }
            if (getClass() != obj.getClass()) {
                return false;
            }
            NonBasicListClass other = (NonBasicListClass) obj;
            return Objects.equals(bigDecimalValue, other.bigDecimalValue)
                    && Objects.equals(enumValue, other.enumValue)
                    && Objects.equals(instantValue, other.instantValue)
                    && Objects.equals(localDateTimeValue, other.localDateTimeValue)
                    && Objects.equals(localDateValue, other.localDateValue)
                    && Objects.equals(localTimeValue, other.localTimeValue)
                    && Objects.equals(stringValue, other.stringValue) && Objects.equals(uuidValue, other.uuidValue);
        }

        @Override
        public String toString() {
            return "NonBasicListClass [stringValue=" + stringValue + ", enumValue=" + enumValue + ", uuidValue="
                    + uuidValue + ", bigDecimalValue=" + bigDecimalValue + ", localDateValue=" + localDateValue
                    + ", localTimeValue=" + localTimeValue + ", localDateTimeValue=" + localDateTimeValue
                    + ", instantValue=" + instantValue + "]";
        }

    }

    static class ChildObjectClass {

        private String id;
        private String code;

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public String getCode() {
            return code;
        }

        public void setCode(String code) {
            this.code = code;
        }

        @Override
        public int hashCode() {
            return Objects.hash(code, id);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null) {
                return false;
            }
            if (getClass() != obj.getClass()) {
                return false;
            }
            ChildObjectClass other = (ChildObjectClass) obj;
            return Objects.equals(code, other.code) && Objects.equals(id, other.id);
        }

        @Override
        public String toString() {
            return "ChildObject [id=" + id + ", code=" + code + "]";
        }

    }

    static class NestedElementsClass {

        private String id;
        private ChildObjectClass nestedRecord;
        private List<ChildObjectClass> listRecord;
        private List<List<ChildObjectClass>> nestedListRecord;
        private List<List<List<ChildObjectClass>>> renestedListRecord;

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public ChildObjectClass getNestedRecord() {
            return nestedRecord;
        }

        public void setNestedRecord(ChildObjectClass nestedRecord) {
            this.nestedRecord = nestedRecord;
        }

        public List<ChildObjectClass> getListRecord() {
            return listRecord;
        }

        public void setListRecord(List<ChildObjectClass> listRecord) {
            this.listRecord = listRecord;
        }

        public List<List<ChildObjectClass>> getNestedListRecord() {
            return nestedListRecord;
        }

        public void setNestedListRecord(List<List<ChildObjectClass>> nestedListRecord) {
            this.nestedListRecord = nestedListRecord;
        }

        public List<List<List<ChildObjectClass>>> getRenestedListRecord() {
            return renestedListRecord;
        }

        public void setRenestedListRecord(List<List<List<ChildObjectClass>>> renestedListRecord) {
            this.renestedListRecord = renestedListRecord;
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, listRecord, nestedListRecord, nestedRecord, renestedListRecord);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null) {
                return false;
            }
            if (getClass() != obj.getClass()) {
                return false;
            }
            NestedElementsClass other = (NestedElementsClass) obj;
            return Objects.equals(id, other.id) && Objects.equals(listRecord, other.listRecord)
                    && Objects.equals(nestedListRecord, other.nestedListRecord)
                    && Objects.equals(nestedRecord, other.nestedRecord)
                    && Objects.equals(renestedListRecord, other.renestedListRecord);
        }

        @Override
        public String toString() {
            return "NestedElements [id=" + id + ", nestedRecord=" + nestedRecord + ", listRecord=" + listRecord
                    + ", nestedListRecord=" + nestedListRecord + ", renestedListRecord=" + renestedListRecord + "]";
        }

    }

    static class MapElementsClass {

        private Map<String, String> simpleMap;
        private Map<String, ChildObjectClass> mapOfRecord;
        private Map<String, Map<String, Integer>> nestedMap;
        private Map<String, Map<String, Map<String, Integer>>> reNestedMap;
        private Map<String, List<String>> mapOfLists;
        private List<Map<String, Long>> listOfMaps;

        public Map<String, String> getSimpleMap() {
            return simpleMap;
        }

        public void setSimpleMap(Map<String, String> simpleMap) {
            this.simpleMap = simpleMap;
        }

        public Map<String, ChildObjectClass> getMapOfRecord() {
            return mapOfRecord;
        }

        public void setMapOfRecord(Map<String, ChildObjectClass> mapOfRecord) {
            this.mapOfRecord = mapOfRecord;
        }

        public Map<String, Map<String, Integer>> getNestedMap() {
            return nestedMap;
        }

        public void setNestedMap(Map<String, Map<String, Integer>> nestedMap) {
            this.nestedMap = nestedMap;
        }

        public Map<String, Map<String, Map<String, Integer>>> getReNestedMap() {
            return reNestedMap;
        }

        public void setReNestedMap(Map<String, Map<String, Map<String, Integer>>> reNestedMap) {
            this.reNestedMap = reNestedMap;
        }

        public Map<String, List<String>> getMapOfLists() {
            return mapOfLists;
        }

        public void setMapOfLists(Map<String, List<String>> mapOfLists) {
            this.mapOfLists = mapOfLists;
        }

        public List<Map<String, Long>> getListOfMaps() {
            return listOfMaps;
        }

        public void setListOfMaps(List<Map<String, Long>> listOfMaps) {
            this.listOfMaps = listOfMaps;
        }

        @Override
        public int hashCode() {
            return Objects.hash(listOfMaps, mapOfLists, mapOfRecord, nestedMap, reNestedMap, simpleMap);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null) {
                return false;
            }
            if (getClass() != obj.getClass()) {
                return false;
            }
            MapElementsClass other = (MapElementsClass) obj;
            return Objects.equals(listOfMaps, other.listOfMaps) && Objects.equals(mapOfLists, other.mapOfLists)
                    && Objects.equals(mapOfRecord, other.mapOfRecord) && Objects.equals(nestedMap, other.nestedMap)
                    && Objects.equals(reNestedMap, other.reNestedMap) && Objects.equals(simpleMap, other.simpleMap);
        }

        @Override
        public String toString() {
            return "MapElementsClass [simpleMap=" + simpleMap + ", mapOfRecord=" + mapOfRecord + ", nestedMap="
                    + nestedMap + ", reNestedMap=" + reNestedMap + ", mapOfLists=" + mapOfLists + ", listOfMaps="
                    + listOfMaps + "]";
        }

    }

    @Nested
    class VariantTypes {

        @Test
        void variantField() throws IOException {

            record VariantRecord(String name, Variant value) {
            }

            var file = ParquetReaderTest.getTestFilePath("beanReadModelVariant");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), VariantRecord.class)) {
                writer.write(new VariantRecord("foo", sampleVariant()));
                writer.write(new VariantRecord("bar", null));
            }

            var readRecord = readRecordModel(BeanWithVariant.class)
                    .beanType(BeanWithVariant::new)
                    .withField("name", STRING, BeanWithVariant::setName)
                    .withField("value", VARIANT, BeanWithVariant::setValue);

            var it = new CarpetReader<>(new File(file), BeanWithVariant.class)
                    .withReadRecordModel(readRecord).iterator();

            var first = it.next();
            assertEquals("foo", first.getName());
            assertSampleVariant(first.getValue());

            var second = it.next();
            assertEquals("bar", second.getName());
            assertNull(second.getValue());
        }

        @Test
        void listOfVariants() throws IOException {

            record VariantList(String name, List<Variant> values) {
            }
            class BeanWithVariantList {
                String name;
                List<Variant> values;
            }

            var writerTest = new ParquetWriterTest<>(VariantList.class);
            writerTest.write(new VariantList("foo", List.of(sampleVariant())),
                    new VariantList("bar", List.of()));

            var readRecord = readRecordModel(BeanWithVariantList.class)
                    .beanType(BeanWithVariantList::new)
                    .withField("name", STRING, (BeanWithVariantList b, String v) -> b.name = v)
                    .withField("values", LIST.ofType(VARIANT),
                            (BeanWithVariantList b, List<Variant> v) -> b.values = v);

            var it = new CarpetReader<>(writerTest.getTestFile(), BeanWithVariantList.class)
                    .withReadRecordModel(readRecord).iterator();

            var first = it.next();
            assertEquals("foo", first.name);
            assertEquals(1, first.values.size());
            assertSampleVariant(first.values.get(0));

            var second = it.next();
            assertEquals("bar", second.name);
            assertTrue(second.values.isEmpty());
        }

        @Test
        void oneLevelListOfVariants() throws IOException {

            record VariantList(String name, List<Variant> values) {
            }
            class BeanWithVariantList {
                String name;
                List<Variant> values;
            }

            var writerTest = new ParquetWriterTest<>(VariantList.class).withLevel(AnnotatedLevels.ONE);
            writerTest.write(new VariantList("foo", List.of(sampleVariant(), sampleVariant())));

            var readRecord = readRecordModel(BeanWithVariantList.class)
                    .beanType(BeanWithVariantList::new)
                    .withField("name", STRING, (BeanWithVariantList b, String v) -> b.name = v)
                    .withField("values", LIST.ofType(VARIANT),
                            (BeanWithVariantList b, List<Variant> v) -> b.values = v);

            var it = new CarpetReader<>(writerTest.getTestFile(), BeanWithVariantList.class)
                    .withReadRecordModel(readRecord).iterator();

            var first = it.next();
            assertEquals("foo", first.name);
            assertEquals(2, first.values.size());
            assertSampleVariant(first.values.get(0));
            assertSampleVariant(first.values.get(1));
        }

        @Test
        void mapOfVariants() throws IOException {

            record VariantMap(String name, Map<String, Variant> values) {
            }
            class BeanWithVariantMap {
                String name;
                Map<String, Variant> values;
            }

            var writerTest = new ParquetWriterTest<>(VariantMap.class);
            writerTest.write(new VariantMap("foo", Map.of("key", sampleVariant())),
                    new VariantMap("bar", Map.of()));

            var readRecord = readRecordModel(BeanWithVariantMap.class)
                    .beanType(BeanWithVariantMap::new)
                    .withField("name", STRING, (BeanWithVariantMap b, String v) -> b.name = v)
                    .withField("values", MAP.ofTypes(STRING, VARIANT),
                            (BeanWithVariantMap b, Map<String, Variant> v) -> b.values = v);

            var it = new CarpetReader<>(writerTest.getTestFile(), BeanWithVariantMap.class)
                    .withReadRecordModel(readRecord).iterator();

            var first = it.next();
            assertEquals("foo", first.name);
            assertSampleVariant(first.values.get("key"));

            var second = it.next();
            assertEquals("bar", second.name);
            assertTrue(second.values.isEmpty());
        }

        private Variant sampleVariant() {
            VariantBuilder builder = new VariantBuilder();
            VariantObjectBuilder object = builder.startObject();
            object.appendKey("a");
            object.appendString("some_value");
            object.appendKey("b");
            object.appendInt(42);
            builder.endObject();
            return builder.build();
        }

        private void assertSampleVariant(Variant variant) {
            assertEquals(Type.OBJECT, variant.getType());
            assertEquals(2, variant.numObjectElements());
            ObjectField f0 = variant.getFieldAtIndex(0);
            assertEquals("a", f0.key);
            assertEquals(Type.STRING, f0.value.getType());
            assertEquals("some_value", f0.value.getString());
            ObjectField f1 = variant.getFieldAtIndex(1);
            assertEquals("b", f1.key);
            assertEquals(Type.INT, f1.value.getType());
            assertEquals(42, f1.value.getInt());
        }

        static class BeanWithVariant {

            private String name;
            private Variant value;

            public String getName() {
                return name;
            }

            public void setName(String name) {
                this.name = name;
            }

            public Variant getValue() {
                return value;
            }

            public void setValue(Variant value) {
                this.value = value;
            }

        }

    }

    @Test
    void canNotMixWriteAndReadModel() {
        var childModelWrite = writeRecordModel(ChildObjectClass.class)
                .withField("id", STRING, ChildObjectClass::getId);
        var childModelRead = readRecordModel(ChildObjectClass.class)
                .beanType(ChildObjectClass::new)
                .withField("id", STRING, ChildObjectClass::setId);

        assertThrows(IllegalArgumentException.class, () -> {
            readRecordModel(NestedElementsClass.class)
                    .beanType(NestedElementsClass::new)
                    .withField("id", STRING, NestedElementsClass::setId)
                    .withField("nestedRecord", childModelWrite, NestedElementsClass::setNestedRecord);
        });
        assertThrows(IllegalArgumentException.class, () -> {
            readRecordModel(NestedElementsClass.class)
                    .beanType(NestedElementsClass::new)
                    .withField("id", STRING, NestedElementsClass::setId)
                    .withField("nestedRecord", LIST.ofType(childModelWrite), NestedElementsClass::setListRecord);
        });
        assertThrows(IllegalArgumentException.class, () -> {
            readRecordModel(MapElementsClass.class)
                    .beanType(MapElementsClass::new)
                    .withField("nestedRecord", MAP.ofTypes(STRING, childModelWrite), MapElementsClass::setMapOfRecord);
        });

        assertThrows(IllegalArgumentException.class, () -> {
            writeRecordModel(NestedElementsClass.class)
                    .withField("id", STRING, NestedElementsClass::getId)
                    .withField("nestedRecord", childModelRead, NestedElementsClass::getNestedRecord);
        });
        assertThrows(IllegalArgumentException.class, () -> {
            writeRecordModel(NestedElementsClass.class)
                    .withField("id", STRING, NestedElementsClass::getId)
                    .withField("nestedRecord", LIST.ofType(childModelRead), NestedElementsClass::getListRecord);
        });
        assertThrows(IllegalArgumentException.class, () -> {
            writeRecordModel(MapElementsClass.class)
                    .withField("nestedRecord", MAP.ofTypes(STRING, childModelRead), MapElementsClass::getMapOfRecord);
        });

    }

}
