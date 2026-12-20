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
import static com.jerolba.carpet.model.FieldTypes.GEOMETRY;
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
import static com.jerolba.carpet.model.FieldTypes.canonicalConstructor;
import static com.jerolba.carpet.model.FieldTypes.readRecordModel;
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
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

import org.apache.parquet.variant.Variant;
import org.apache.parquet.variant.Variant.ObjectField;
import org.apache.parquet.variant.Variant.Type;
import org.apache.parquet.variant.VariantBuilder;
import org.apache.parquet.variant.VariantObjectBuilder;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;

import com.jerolba.carpet.AnnotatedLevels;
import com.jerolba.carpet.CarpetReader;
import com.jerolba.carpet.CarpetWriter;
import com.jerolba.carpet.ParquetReaderTest;
import com.jerolba.carpet.ParquetWriterTest;
import com.jerolba.carpet.RecordTypeConversionException;
import com.jerolba.carpet.TimeUnit;
import com.jerolba.carpet.annotation.ParquetGeometry;
import com.jerolba.carpet.io.FileSystemOutputFile;
import com.jerolba.carpet.model.ReadRecordModelType;

class ValueObjectReadRecordModelTest {

    enum Category {
        ONE, TWO, THREE
    }

    @Test
    void modelFactory() throws IOException {

        record PrimitiveClass(byte byteValue, short shortValue, int integerValue, long longValue,
                float floatValue, double doubleValue, boolean booleanValue) {
        }

        var file = ParquetReaderTest.getTestFilePath("modelFactory");
        try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), PrimitiveClass.class)) {
            writer.write(new PrimitiveClass((byte) 1, (short) 10, 100, 1000L, 10000.0f, 100000.0, true));
            writer.write(new PrimitiveClass((byte) 2, (short) 20, 200, 2000L, 20000.0f, 200000.0, false));
        }

        var carpetReader = new CarpetReader<>(new File(file), PrimitiveClass.class)
                .withReadRecordModel((clazz, schema, config) -> readRecordModel(clazz)
                        .valueObjectType(canonicalConstructor(PrimitiveClass.class))
                        .withField("byteValue", BYTE.notNull())
                        .withField("shortValue", SHORT.notNull())
                        .withField("integerValue", INTEGER.notNull())
                        .withField("longValue", LONG.notNull())
                        .withField("floatValue", FLOAT.notNull())
                        .withField("doubleValue", DOUBLE.notNull())
                        .withField("booleanValue", BOOLEAN.notNull()));
        var it = carpetReader.iterator();

        var v1 = new PrimitiveClass((byte) 1, (short) 10, 100, 1000L, 10000.0f, 100000.0, true);
        assertEquals(v1, it.next());
    }

    @Nested
    class ConstructorArguments {

        record Nullable(Integer i, Long l, Double d, String s) {
        }

        record Primitives(int i, long l, double d, String s) {
        }

        private String writeNullable() throws IOException {
            var file = ParquetReaderTest.getTestFilePath("readModelConstructorArguments");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Nullable.class)) {
                writer.write(new Nullable(1, 2L, 3.5, "a"));
                writer.write(new Nullable(null, null, null, null));
                writer.write(new Nullable(4, 5L, 6.5, "b"));
            }
            return file;
        }

        @Test
        void canonicalConstructorReadsPrimitivesWithDefaultsForNulls() throws IOException {
            var file = writeNullable();
            var model = readRecordModel(Primitives.class)
                    .valueObjectType(canonicalConstructor(Primitives.class))
                    .withField("i", INTEGER.notNull())
                    .withField("l", LONG.notNull())
                    .withField("d", DOUBLE.notNull())
                    .withField("s", STRING);

            var reader = new CarpetReader<>(new File(file), Primitives.class).withReadRecordModel(model);

            assertEquals(List.of(new Primitives(1, 2L, 3.5, "a"), new Primitives(0, 0L, 0.0, null),
                    new Primitives(4, 5L, 6.5, "b")), reader.toList());
        }

        @Test
        void customConstructorFunctionReceivesTheValuesInAnArray() throws IOException {
            var file = writeNullable();
            var model = readRecordModel(Primitives.class)
                    .valueObjectType(args -> new Primitives((Integer) args[0] * 10, (Long) args[1] * 10,
                            (Double) args[2] * 10, args[3] == null ? "none" : (String) args[3]))
                    .withField("i", INTEGER.notNull())
                    .withField("l", LONG.notNull())
                    .withField("d", DOUBLE.notNull())
                    .withField("s", STRING);

            var reader = new CarpetReader<>(new File(file), Primitives.class).withReadRecordModel(model);

            assertEquals(List.of(new Primitives(10, 20L, 35.0, "a"), new Primitives(0, 0L, 0.0, "none"),
                    new Primitives(40, 50L, 65.0, "b")), reader.toList());
        }
    }

    @Nested
    class ReadModelValidation {

        record Person(String name) {
        }

        record OtherPerson(String name) {
        }

        @Test
        void modelBuiltForAnotherClassIsRejected() throws IOException {
            var file = ParquetReaderTest.getTestFilePath("readModelClassMismatch");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Person.class)) {
                writer.write(new Person("foo"));
            }

            @SuppressWarnings({ "unchecked", "rawtypes" })
            ReadRecordModelType<Person> wrongModel = (ReadRecordModelType) readRecordModel(OtherPerson.class)
                    .valueObjectType(canonicalConstructor(OtherPerson.class))
                    .withField("name", STRING);

            var reader = new CarpetReader<>(new File(file), Person.class).withReadRecordModel(wrongModel);

            var exception = assertThrows(RecordTypeConversionException.class, reader::iterator);
            assertTrue(exception.getMessage().contains(Person.class.getName()));
            assertTrue(exception.getMessage().contains(OtherPerson.class.getName()));
        }

        @Test
        void nullModelIsRejected() throws IOException {
            var file = ParquetReaderTest.getTestFilePath("readModelNull");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Person.class)) {
                writer.write(new Person("foo"));
            }

            var reader = new CarpetReader<>(new File(file), Person.class)
                    .withReadRecordModel((clazz, schema, config) -> null);

            var exception = assertThrows(RecordTypeConversionException.class, reader::iterator);
            assertTrue(exception.getMessage().contains(Person.class.getName()));
        }

        @Test
        void primitiveComponentRequiresNotNull() throws IOException {
            record Primitive(int value) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelPrimitiveNotNull");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Primitive.class)) {
                writer.write(new Primitive(1));
            }

            var readRecord = readRecordModel(Primitive.class)
                    .valueObjectType(canonicalConstructor(Primitive.class))
                    .withField("value", INTEGER);

            var reader = new CarpetReader<>(new File(file), Primitive.class).withReadRecordModel(readRecord);

            var exception = assertThrows(RecordTypeConversionException.class, reader::iterator);
            assertTrue(exception.getMessage().contains("notNull"));
        }

        @Test
        void fieldCountMismatchIsRejected() throws IOException {
            record Pair(String name, int age) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelFieldCountMismatch");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Pair.class)) {
                writer.write(new Pair("foo", 42));
            }

            var readRecord = readRecordModel(Pair.class)
                    .valueObjectType(canonicalConstructor(Pair.class))
                    .withField("name", STRING);

            var reader = new CarpetReader<>(new File(file), Pair.class).withReadRecordModel(readRecord);

            var exception = assertThrows(RecordTypeConversionException.class, reader::iterator);
            assertTrue(exception.getMessage().contains("1"));
            assertTrue(exception.getMessage().contains("2"));
        }

        @Test
        void componentTypeMismatchIsRejected() throws IOException {
            record Typed(String name) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelTypeMismatch");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Typed.class)) {
                writer.write(new Typed("foo"));
            }

            var readRecord = readRecordModel(Typed.class)
                    .valueObjectType(canonicalConstructor(Typed.class))
                    .withField("name", INTEGER.notNull());

            var reader = new CarpetReader<>(new File(file), Typed.class).withReadRecordModel(readRecord);

            var exception = assertThrows(RecordTypeConversionException.class, reader::iterator);
            assertTrue(exception.getMessage().contains("name"));
        }

        @Test
        void fieldOrderMismatchIsRejected() throws IOException {
            record Pair(String name, int age) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelFieldOrderMismatch");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Pair.class)) {
                writer.write(new Pair("foo", 42));
            }

            var readRecord = readRecordModel(Pair.class)
                    .valueObjectType(canonicalConstructor(Pair.class))
                    .withField("age", INTEGER.notNull())
                    .withField("name", STRING);

            var reader = new CarpetReader<>(new File(file), Pair.class).withReadRecordModel(readRecord);

            var exception = assertThrows(RecordTypeConversionException.class, reader::iterator);
            assertTrue(exception.getMessage().contains("age"));
        }

        @Test
        void missingPrimitiveColumnUsesDefaultValue() throws IOException {
            record Source(String other) {
            }
            record PrimitiveDefaults(int count) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelMissingPrimitive");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Source.class)) {
                writer.write(new Source("foo"));
            }

            var readRecord = readRecordModel(PrimitiveDefaults.class)
                    .valueObjectType(canonicalConstructor(PrimitiveDefaults.class))
                    .withField("count", INTEGER.notNull());

            var it = new CarpetReader<>(new File(file), PrimitiveDefaults.class)
                    .withReadRecordModel(readRecord)
                    .withFailOnMissingColumn(false)
                    .iterator();

            assertEquals(new PrimitiveDefaults(0), it.next());
        }

        @Test
        void missingBoxedColumnIsNullEvenWhenNotNull() throws IOException {
            record Source(String other) {
            }
            record BoxedDefaults(Integer count) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelMissingBoxed");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Source.class)) {
                writer.write(new Source("foo"));
            }

            var readRecord = readRecordModel(BoxedDefaults.class)
                    .valueObjectType(canonicalConstructor(BoxedDefaults.class))
                    .withField("count", INTEGER.notNull());

            var it = new CarpetReader<>(new File(file), BoxedDefaults.class)
                    .withReadRecordModel(readRecord)
                    .withFailOnMissingColumn(false)
                    .iterator();

            assertEquals(new BoxedDefaults(null), it.next());
        }

        @Test
        void failOnNullForPrimitivesIsApplied() throws IOException {
            record Source(Integer count) {
            }
            record PrimitiveRead(int count) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelNullForPrimitive");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Source.class)) {
                writer.write(new Source(null));
            }

            var readRecord = readRecordModel(PrimitiveRead.class)
                    .valueObjectType(canonicalConstructor(PrimitiveRead.class))
                    .withField("count", INTEGER.notNull());

            var reader = new CarpetReader<>(new File(file), PrimitiveRead.class)
                    .withReadRecordModel(readRecord)
                    .withFailOnNullForPrimitives(true);

            assertThrows(RecordTypeConversionException.class, reader::iterator);
        }

        class NonRecordDefaults {
            final int primitive;
            final long primitiveLong;
            final boolean primitiveFlag;
            final Integer boxedNotNull;
            final Integer nullable;
            final String text;

            NonRecordDefaults(Object[] args) {
                this.primitive = (int) args[0];
                this.primitiveLong = (long) args[1];
                this.primitiveFlag = (boolean) args[2];
                this.boxedNotNull = (Integer) args[3];
                this.nullable = (Integer) args[4];
                this.text = (String) args[5];
            }
        }

        private ReadRecordModelType<NonRecordDefaults> nonRecordDefaultsModel() {
            return readRecordModel(NonRecordDefaults.class)
                    .valueObjectType(NonRecordDefaults::new)
                    .withField("primitive", INTEGER.notNull())
                    .withField("primitiveLong", LONG.notNull())
                    .withField("primitiveFlag", BOOLEAN.notNull())
                    .withField("boxedNotNull", INTEGER.notNull())
                    .withField("nullable", INTEGER)
                    .withField("text", STRING.notNull());
        }

        private void assertNonRecordDefaults(NonRecordDefaults value) {
            // notNull() means a primitive parameter: it receives the default of its type
            assertEquals(0, value.primitive);
            assertEquals(0L, value.primitiveLong);
            assertEquals(false, value.primitiveFlag);
            // documented consequence: a boxed parameter declared notNull() is not null
            assertEquals(0, value.boxedNotNull);
            // anything not declared notNull() is null
            assertNull(value.nullable);
            assertNull(value.text);
        }

        @Test
        void nonRecordMissingColumnsUseDefaultsOfNotNullFields() throws IOException {
            record Source(String other) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelNonRecordMissingDefaults");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Source.class)) {
                writer.write(new Source("foo"));
            }

            var it = new CarpetReader<>(new File(file), NonRecordDefaults.class)
                    .withReadRecordModel(nonRecordDefaultsModel())
                    .withFailOnMissingColumn(false)
                    .iterator();

            assertNonRecordDefaults(it.next());
        }

        @Test
        void nonRecordNullValuesUseDefaultsOfNotNullFields() throws IOException {
            record Source(Integer primitive, Long primitiveLong, Boolean primitiveFlag, Integer boxedNotNull,
                    Integer nullable, String text) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelNonRecordNullDefaults");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Source.class)) {
                writer.write(new Source(null, null, null, null, null, null));
            }

            var it = new CarpetReader<>(new File(file), NonRecordDefaults.class)
                    .withReadRecordModel(nonRecordDefaultsModel())
                    .iterator();

            assertNonRecordDefaults(it.next());
        }

        @Test
        void nonRecordValuesAreNotReplacedByDefaults() throws IOException {
            record Source(Integer primitive, Long primitiveLong, Boolean primitiveFlag, Integer boxedNotNull,
                    Integer nullable, String text) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelNonRecordValues");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Source.class)) {
                writer.write(new Source(1, 2L, true, 3, 4, "foo"));
                writer.write(new Source(null, null, null, null, null, null));
            }

            var it = new CarpetReader<>(new File(file), NonRecordDefaults.class)
                    .withReadRecordModel(nonRecordDefaultsModel())
                    .iterator();

            var first = it.next();
            assertEquals(1, first.primitive);
            assertEquals(2L, first.primitiveLong);
            assertEquals(true, first.primitiveFlag);
            assertEquals(3, first.boxedNotNull);
            assertEquals(4, first.nullable);
            assertEquals("foo", first.text);

            // The defaults of the previous row are not leaked into the next one
            assertNonRecordDefaults(it.next());
        }

        @Test
        void explicitConstructorIsSupportedForNonRecords() throws IOException {
            record Source(String name) {
            }
            class NonRecord {
                private final String name;

                NonRecord(String name) {
                    this.name = name;
                }
            }

            var file = ParquetReaderTest.getTestFilePath("readModelNonRecord");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), Source.class)) {
                writer.write(new Source("foo"));
            }

            var readRecord = readRecordModel(NonRecord.class)
                    .valueObjectType(args -> new NonRecord((String) args[0]))
                    .withField("name", STRING);

            var it = new CarpetReader<>(new File(file), NonRecord.class).withReadRecordModel(readRecord).iterator();

            assertEquals("foo", it.next().name);
        }

        @Test
        void geometryModelFeedsGeometrySubtypeComponent() throws IOException {
            record Source(String id, @ParquetGeometry Geometry geometry) {
            }
            record Target(String id, Point geometry) {
            }

            var point = new GeometryFactory().createPoint(new Coordinate(1.0, 2.0));
            var writerTest = new ParquetWriterTest<>(Source.class);
            writerTest.write(new Source("foo", point));

            var readRecord = readRecordModel(Target.class)
                    .valueObjectType(canonicalConstructor(Target.class))
                    .withField("id", STRING)
                    .withField("geometry", GEOMETRY.asParquetGeometry(null));

            var it = new CarpetReader<>(writerTest.getTestFile(), Target.class)
                    .withReadRecordModel(readRecord)
                    .iterator();

            assertEquals(new Target("foo", point), it.next());
        }

        record Child(String id, int value) {
        }

        @Test
        void nestedValueObjectComponentTypeMismatchIsRejected() throws IOException {
            record Parent(String name, Child child) {
            }

            var writerTest = new ParquetWriterTest<>(Parent.class);
            writerTest.write(new Parent("foo", new Child("bar", 1)));

            var childModel = readRecordModel(Child.class)
                    .valueObjectType(canonicalConstructor(Child.class))
                    .withField("id", STRING)
                    .withField("value", LONG.notNull());
            var readRecord = readRecordModel(Parent.class)
                    .valueObjectType(canonicalConstructor(Parent.class))
                    .withField("name", STRING)
                    .withField("child", childModel);

            var reader = new CarpetReader<>(writerTest.getTestFile(), Parent.class).withReadRecordModel(readRecord);

            var exception = assertThrows(RecordTypeConversionException.class, reader::iterator);
            assertTrue(exception.getMessage().contains(Child.class.getName()));
            assertTrue(exception.getMessage().contains("value"));
        }

        @Test
        void nestedValueObjectInCollectionIsValidated() throws IOException {
            record Parent(String name, List<Child> children) {
            }

            var writerTest = new ParquetWriterTest<>(Parent.class);
            writerTest.write(new Parent("foo", List.of(new Child("bar", 1))));

            var childModel = readRecordModel(Child.class)
                    .valueObjectType(canonicalConstructor(Child.class))
                    .withField("id", STRING)
                    .withField("value", INTEGER);
            var readRecord = readRecordModel(Parent.class)
                    .valueObjectType(canonicalConstructor(Parent.class))
                    .withField("name", STRING)
                    .withField("children", LIST.ofType(childModel));

            var reader = new CarpetReader<>(writerTest.getTestFile(), Parent.class).withReadRecordModel(readRecord);

            var exception = assertThrows(RecordTypeConversionException.class, reader::iterator);
            assertTrue(exception.getMessage().contains("notNull"));
        }

        @Test
        void collectionComponentAcceptsListModel() throws IOException {
            record Values(String name, Collection<Integer> values) {
            }

            var writerTest = new ParquetWriterTest<>(Values.class);
            writerTest.write(new Values("foo", List.of(1, 2)));

            var readRecord = readRecordModel(Values.class)
                    .valueObjectType(canonicalConstructor(Values.class))
                    .withField("name", STRING)
                    .withField("values", LIST.ofType(INTEGER));

            var it = new CarpetReader<>(writerTest.getTestFile(), Values.class)
                    .withReadRecordModel(readRecord).iterator();

            assertEquals(List.of(1, 2), it.next().values());
        }

        @Test
        void concreteCollectionComponentRequiresMatchingImplementation() throws IOException {
            record Values(String name, LinkedList<Integer> values) {
            }

            var writerTest = new ParquetWriterTest<>(Values.class);
            writerTest.write(new Values("foo", new LinkedList<>(List.of(1, 2))));

            var defaultImplementation = readRecordModel(Values.class)
                    .valueObjectType(canonicalConstructor(Values.class))
                    .withField("name", STRING)
                    .withField("values", LIST.ofType(INTEGER));

            var reader = new CarpetReader<>(writerTest.getTestFile(), Values.class)
                    .withReadRecordModel(defaultImplementation);
            var exception = assertThrows(RecordTypeConversionException.class, reader::iterator);
            assertTrue(exception.getMessage().contains(ArrayList.class.getName()));
            assertTrue(exception.getMessage().contains(LinkedList.class.getName()));

            var linkedImplementation = readRecordModel(Values.class)
                    .valueObjectType(canonicalConstructor(Values.class))
                    .withField("name", STRING)
                    .withField("values", LIST.ofType(INTEGER).implementedBy(LinkedList.class));

            var it = new CarpetReader<>(writerTest.getTestFile(), Values.class)
                    .withReadRecordModel(linkedImplementation).iterator();
            assertEquals(new LinkedList<>(List.of(1, 2)), it.next().values());
        }

        @Test
        void concreteMapComponentRequiresMatchingImplementation() throws IOException {
            record Values(String name, SortedMap<String, Integer> values) {
            }

            var writerTest = new ParquetWriterTest<>(Values.class);
            writerTest.write(new Values("foo", new TreeMap<>(Map.of("a", 1))));

            var defaultImplementation = readRecordModel(Values.class)
                    .valueObjectType(canonicalConstructor(Values.class))
                    .withField("name", STRING)
                    .withField("values", MAP.ofTypes(STRING, INTEGER));

            var reader = new CarpetReader<>(writerTest.getTestFile(), Values.class)
                    .withReadRecordModel(defaultImplementation);
            assertThrows(RecordTypeConversionException.class, reader::iterator);

            var treeImplementation = readRecordModel(Values.class)
                    .valueObjectType(canonicalConstructor(Values.class))
                    .withField("name", STRING)
                    .withField("values", MAP.ofTypes(STRING, INTEGER).implementedBy(TreeMap.class));

            var it = new CarpetReader<>(writerTest.getTestFile(), Values.class)
                    .withReadRecordModel(treeImplementation).iterator();
            assertEquals(new TreeMap<>(Map.of("a", 1)), it.next().values());
        }
    }

    @Nested
    class SimpleTypes {

        @Test
        void primitiveClass() throws IOException {

            record PrimitiveClass(byte byteValue, short shortValue, int integerValue, long longValue,
                    float floatValue, double doubleValue, boolean booleanValue) {
            }

            var file = ParquetReaderTest.getTestFilePath("primitiveClass");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)),
                    PrimitiveClass.class)) {
                writer.write(new PrimitiveClass((byte) 1, (short) 10, 100, 1000L, 10000.0f, 100000.0, true));
                writer.write(new PrimitiveClass((byte) 2, (short) 20, 200, 2000L, 20000.0f, 200000.0, false));
            }

            ReadRecordModelType<PrimitiveClass> readRecord = readRecordModel(PrimitiveClass.class)
                    .valueObjectType(canonicalConstructor(PrimitiveClass.class))
                    .withField("byteValue", BYTE.notNull())
                    .withField("shortValue", SHORT.notNull())
                    .withField("integerValue", INTEGER.notNull())
                    .withField("longValue", LONG.notNull())
                    .withField("floatValue", FLOAT.notNull())
                    .withField("doubleValue", DOUBLE.notNull())
                    .withField("booleanValue", BOOLEAN.notNull());

            var carpetReader = new CarpetReader<>(new File(file), PrimitiveClass.class)
                    .withReadRecordModel(readRecord);
            var it = carpetReader.iterator();

            var v1 = new PrimitiveClass((byte) 1, (short) 10, 100, 1000L, 10000.0f, 100000.0, true);
            var v2 = new PrimitiveClass((byte) 2, (short) 20, 200, 2000L, 20000.0f, 200000.0, false);
            assertEquals(v1, it.next());
            assertEquals(v2, it.next());
        }

        @Test
        void objectClass() throws IOException {

            record ObjectClass(Byte byteValue, Short shortValue, Integer integerValue, Long longValue,
                    Float floatValue, Double doubleValue, Boolean booleanValue) {
            }

            var file = ParquetReaderTest.getTestFilePath("objectClass");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), ObjectClass.class)) {
                writer.write(new ObjectClass((byte) 1, (short) 10, 100, 1000L, 10000.0f, 100000.0, true));
                writer.write(new ObjectClass((byte) 2, (short) 20, 200, 2000L, 20000.0f, 200000.0, false));
                writer.write(new ObjectClass(null, null, null, null, null, null, null));
            }

            ReadRecordModelType<ObjectClass> readRecord = readRecordModel(ObjectClass.class)
                    .valueObjectType(canonicalConstructor(ObjectClass.class))
                    .withField("byteValue", BYTE)
                    .withField("shortValue", SHORT)
                    .withField("integerValue", INTEGER)
                    .withField("longValue", LONG)
                    .withField("floatValue", FLOAT)
                    .withField("doubleValue", DOUBLE)
                    .withField("booleanValue", BOOLEAN);

            var carpetReader = new CarpetReader<>(new File(file), ObjectClass.class)
                    .withReadRecordModel(readRecord);
            var it = carpetReader.iterator();

            var v1 = new ObjectClass((byte) 1, (short) 10, 100, 1000L, 10000.0f, 100000.0, true);
            var v2 = new ObjectClass((byte) 2, (short) 20, 200, 2000L, 20000.0f, 200000.0, false);
            var v3 = new ObjectClass(null, null, null, null, null, null, null);

            assertEquals(v1, it.next());
            assertEquals(v2, it.next());
            assertEquals(v3, it.next());
        }

        @Test
        void nonBasicClass() throws IOException {

            record NonBasicClass(String stringValue, Category enumValue, UUID uuidValue,
                    BigDecimal bigDecimalValue, LocalDate localDateValue, LocalTime localTimeValue,
                    LocalDateTime localDateTimeValue, Instant instantValue) {
            }

            var file = ParquetReaderTest.getTestFilePath("nonBasicClass");
            UUID uuid1 = java.util.UUID.randomUUID();
            UUID uuid2 = java.util.UUID.randomUUID();
            Instant now = Instant.now();

            try (var writer = new CarpetWriter.Builder<>(new FileSystemOutputFile(new File(file)), NonBasicClass.class)
                    .withDefaultDecimal(20, 3)
                    .withDefaultTimeUnit(TimeUnit.NANOS)
                    .build()) {
                writer.write(new NonBasicClass("foo", Category.ONE, uuid1, new BigDecimal("1.0"),
                        LocalDate.of(2024, 8, 20), LocalTime.of(16, 4, 23, 202000000),
                        LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000), now));
                writer.write(new NonBasicClass("bar", Category.TWO, uuid2, new BigDecimal("2.0"),
                        LocalDate.of(2025, 9, 21), LocalTime.of(17, 5, 24, 203000000),
                        LocalDateTime.of(2025, 9, 21, 17, 5, 24, 203000000), now));
                writer.write(new NonBasicClass(null, null, null, null, null, null, null, null));
            }

            ReadRecordModelType<NonBasicClass> readRecord = readRecordModel(NonBasicClass.class)
                    .valueObjectType(canonicalConstructor(NonBasicClass.class))
                    .withField("stringValue", STRING)
                    .withField("enumValue", ENUM.ofType(Category.class))
                    .withField("uuidValue", UUID)
                    .withField("bigDecimalValue", BIG_DECIMAL)
                    .withField("localDateValue", LOCAL_DATE)
                    .withField("localTimeValue", LOCAL_TIME)
                    .withField("localDateTimeValue", LOCAL_DATE_TIME)
                    .withField("instantValue", INSTANT);

            var carpetReader = new CarpetReader<>(new File(file), NonBasicClass.class)
                    .withReadRecordModel(readRecord);
            var it = carpetReader.iterator();

            NonBasicClass v1 = new NonBasicClass("foo", Category.ONE, uuid1, new BigDecimal("1.000"),
                    LocalDate.of(2024, 8, 20), LocalTime.of(16, 4, 23, 202000000),
                    LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000), now);

            NonBasicClass v2 = new NonBasicClass("bar", Category.TWO, uuid2, new BigDecimal("2.000"),
                    LocalDate.of(2025, 9, 21), LocalTime.of(17, 5, 24, 203000000),
                    LocalDateTime.of(2025, 9, 21, 17, 5, 24, 203000000), now);

            NonBasicClass v3 = new NonBasicClass(null, null, null, null, null, null, null, null);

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

        record ObjectListsClass(List<Byte> byteValue, List<Short> shortValue, List<Integer> integerValue,
                List<Long> longValue, List<Float> floatValue, List<Double> doubleValue,
                List<Boolean> booleanValue) {
        }

        record ObjectCustomListsClass(List<Byte> byteValue, List<Short> shortValue, Set<Integer> integerValue,
                Set<Long> longValue, List<Float> floatValue, List<Double> doubleValue,
                List<Boolean> booleanValue) {
        }

        ReadRecordModelType<ObjectCustomListsClass> readRecordBasic = readRecordModel(ObjectCustomListsClass.class)
                .valueObjectType(canonicalConstructor(ObjectCustomListsClass.class))
                .withField("byteValue", LIST.ofType(BYTE))
                .withField("shortValue", LIST.ofType(SHORT))
                .withField("integerValue", SET.ofType(INTEGER).implementedBy(TreeSet.class))
                .withField("longValue", SET.ofType(LONG).implementedBy(HashSet.class))
                .withField("floatValue", LIST.ofType(FLOAT))
                .withField("doubleValue", LIST.ofType(DOUBLE).implementedBy(ArrayList.class))
                .withField("booleanValue", LIST.ofType(BOOLEAN).implementedBy(LinkedList.class));

        record NonBasicListClass(List<String> stringValue, List<Category> enumValue,
                List<UUID> uuidValue, List<BigDecimal> bigDecimalValue, List<LocalDate> localDateValue,
                List<LocalTime> localTimeValue, List<LocalDateTime> localDateTimeValue,
                List<Instant> instantValue) {
        }

        ReadRecordModelType<NonBasicListClass> readRecordObject = readRecordModel(NonBasicListClass.class)
                .valueObjectType(canonicalConstructor(NonBasicListClass.class))
                .withField("stringValue", LIST.ofType(STRING))
                .withField("enumValue", LIST.ofType(ENUM.ofType(Category.class)))
                .withField("uuidValue", LIST.ofType(UUID))
                .withField("bigDecimalValue", LIST.ofType(BIG_DECIMAL))
                .withField("localDateValue", LIST.ofType(LOCAL_DATE))
                .withField("localTimeValue", LIST.ofType(LOCAL_TIME))
                .withField("localDateTimeValue", LIST.ofType(LOCAL_DATE_TIME))
                .withField("instantValue", LIST.ofType(INSTANT));

        @Nested
        class ThreeLevelList {

            @Test
            void objectListsClass() throws IOException {
                var file = ParquetReaderTest.getTestFilePath("objectListsClass");
                try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)),
                        ObjectListsClass.class)) {
                    writer.write(
                            new ObjectListsClass(List.of((byte) 1, (byte) 3), List.of((short) 10, (short) 30),
                                    List.of(100, 300), List.of(1000L, 3000L), List.of(10000.0f, 30000.0f),
                                    List.of(100000.0, 300000.0),
                                    List.of(true, false)));
                    writer.write(
                            new ObjectListsClass(asList((byte) 2, null), asList((short) 20, null),
                                    asList(200, 400), asList(2000L, null), asList(20000.0f, null),
                                    asList(200000.0, null), asList(false, null)));
                    writer.write(new ObjectListsClass(List.of(), List.of(), List.of(), List.of(), List.of(),
                            List.of(), List.of()));
                    writer.write(new ObjectListsClass(null, null, null, null, null, null, null));
                }

                var carpetReader = new CarpetReader<>(new File(file), ObjectCustomListsClass.class)
                        .withReadRecordModel(readRecordBasic);

                var it = carpetReader.iterator();

                ObjectCustomListsClass v1 = new ObjectCustomListsClass(List.of((byte) 1, (byte) 3),
                        List.of((short) 10, (short) 30),
                        Set.of(100, 300), Set.of(1000L, 3000L), List.of(10000.0f, 30000.0f),
                        List.of(100000.0, 300000.0),
                        List.of(true, false));

                ObjectCustomListsClass v2 = new ObjectCustomListsClass(asList((byte) 2, null), asList((short) 20, null),
                        new HashSet<>(asList(200, 400)), new HashSet<>(asList(2000L, null)), asList(20000.0f, null),
                        asList(200000.0, null), asList(false, null));

                ObjectCustomListsClass v3 = new ObjectCustomListsClass(List.of(), List.of(), Set.of(), Set.of(),
                        List.of(), List.of(), List.of());

                ObjectCustomListsClass v4 = new ObjectCustomListsClass(null, null, null, null, null, null, null);

                ObjectCustomListsClass first = it.next();
                assertEquals(v1, first);
                assertEquals(v2, it.next());
                assertEquals(v3, it.next());
                assertEquals(v4, it.next());

                assertTrue(first.doubleValue() instanceof ArrayList<?>);
                assertTrue(first.booleanValue() instanceof LinkedList<?>);
                assertTrue(first.integerValue() instanceof TreeSet<?>);
                assertTrue(first.longValue() instanceof HashSet<?>);
            }

            @Test
            void nonBasicListClass() throws IOException {
                var file = ParquetReaderTest.getTestFilePath("nonBasicListClass");
                try (var writer = new CarpetWriter.Builder<>(new FileSystemOutputFile(new File(file)),
                        NonBasicListClass.class)
                                .withDefaultDecimal(20, 3)
                                .withDefaultTimeUnit(TimeUnit.NANOS)
                                .build()) {
                    writer.write(
                            new NonBasicListClass(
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
                            new NonBasicListClass(
                                    asList("bar", null),
                                    asList(Category.TWO, null),
                                    asList(uuid2, null),
                                    asList(new BigDecimal("2.0"), null),
                                    asList(LocalDate.of(2025, 9, 21), null),
                                    asList(LocalTime.of(17, 5, 24, 203000000), null),
                                    asList(LocalDateTime.of(2025, 9, 21, 17, 5, 24, 203000000), null),
                                    asList(now, null)));
                    writer.write(new NonBasicListClass(null, null, null, null, null, null, null, null));
                }

                var carpetReader = new CarpetReader<>(new File(file), NonBasicListClass.class)
                        .withReadRecordModel(readRecordObject);
                var it = carpetReader.iterator();

                NonBasicListClass v1 = new NonBasicListClass(
                        List.of("foo", "off"),
                        List.of(Category.ONE, Category.THREE),
                        List.of(uuid1, uuid3),
                        List.of(new BigDecimal("1.000"), new BigDecimal("3.000")),
                        List.of(LocalDate.of(2024, 8, 20), LocalDate.of(2026, 10, 22)),
                        List.of(LocalTime.of(16, 4, 23, 202000000), LocalTime.of(18, 6, 25, 204000000)),
                        List.of(LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000),
                                LocalDateTime.of(2026, 10, 22, 18, 6, 25, 204000000)),
                        List.of(now, tomorrow));

                NonBasicListClass v2 = new NonBasicListClass(
                        asList("bar", null),
                        asList(Category.TWO, null),
                        asList(uuid2, null),
                        asList(new BigDecimal("2.000"), null),
                        asList(LocalDate.of(2025, 9, 21), null),
                        asList(LocalTime.of(17, 5, 24, 203000000), null),
                        asList(LocalDateTime.of(2025, 9, 21, 17, 5, 24, 203000000), null),
                        asList(now, null));

                NonBasicListClass v3 = new NonBasicListClass(null, null, null, null, null, null, null, null);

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
                        ObjectListsClass.class)
                                .withLevelStructure(AnnotatedLevels.TWO)
                                .build()) {
                    writer.write(
                            new ObjectListsClass(List.of((byte) 1, (byte) 3), List.of((short) 10, (short) 30),
                                    List.of(100, 300), List.of(1000L, 3000L), List.of(10000.0f, 30000.0f),
                                    List.of(100000.0, 300000.0),
                                    List.of(true, false)));
                    // 2-Level list doesn't support null values
                    writer.write(
                            new ObjectListsClass(List.of((byte) 2), List.of((short) 20),
                                    List.of(200), List.of(2000L), List.of(20000.0f),
                                    List.of(200000.0), List.of(false)));
                    writer.write(new ObjectListsClass(List.of(), List.of(), List.of(), List.of(), List.of(),
                            List.of(), List.of()));
                    writer.write(new ObjectListsClass(null, null, null, null, null, null, null));
                }

                var carpetReader = new CarpetReader<>(new File(file), ObjectCustomListsClass.class)
                        .withReadRecordModel(readRecordBasic);
                var it = carpetReader.iterator();

                ObjectCustomListsClass v1 = new ObjectCustomListsClass(List.of((byte) 1, (byte) 3),
                        List.of((short) 10, (short) 30),
                        Set.of(100, 300), Set.of(1000L, 3000L), List.of(10000.0f, 30000.0f),
                        List.of(100000.0, 300000.0),
                        List.of(true, false));

                ObjectCustomListsClass v2 = new ObjectCustomListsClass(List.of((byte) 2), List.of((short) 20),
                        Set.of(200), Set.of(2000L), List.of(20000.0f),
                        List.of(200000.0), List.of(false));

                ObjectCustomListsClass v3 = new ObjectCustomListsClass(List.of(), List.of(), Set.of(), Set.of(),
                        List.of(), List.of(), List.of());

                ObjectCustomListsClass v4 = new ObjectCustomListsClass(null, null, null, null, null, null, null);

                assertEquals(v1, it.next());
                assertEquals(v2, it.next());
                assertEquals(v3, it.next());
                assertEquals(v4, it.next());
            }

            @Test
            void nonBasicListClass() throws IOException {
                var file = ParquetReaderTest.getTestFilePath("nonBasicListClass");

                try (var writer = new CarpetWriter.Builder<>(new FileSystemOutputFile(new File(file)),
                        NonBasicListClass.class)
                                .withDefaultDecimal(20, 3)
                                .withDefaultTimeUnit(TimeUnit.NANOS)
                                .build()) {
                    writer.write(
                            new NonBasicListClass(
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
                            new NonBasicListClass(
                                    asList("bar", null),
                                    asList(Category.TWO, null),
                                    asList(uuid2, null),
                                    asList(new BigDecimal("2.0"), null),
                                    asList(LocalDate.of(2025, 9, 21), null),
                                    asList(LocalTime.of(17, 5, 24, 203000000), null),
                                    asList(LocalDateTime.of(2025, 9, 21, 17, 5, 24, 203000000), null),
                                    asList(now, null)));
                    writer.write(new NonBasicListClass(null, null, null, null, null, null, null, null));
                }

                var carpetReader = new CarpetReader<>(new File(file), NonBasicListClass.class)
                        .withReadRecordModel(readRecordObject);
                var it = carpetReader.iterator();

                NonBasicListClass v1 = new NonBasicListClass(
                        List.of("foo", "off"),
                        List.of(Category.ONE, Category.THREE),
                        List.of(uuid1, uuid3),
                        List.of(new BigDecimal("1.000"), new BigDecimal("3.000")),
                        List.of(LocalDate.of(2024, 8, 20), LocalDate.of(2026, 10, 22)),
                        List.of(LocalTime.of(16, 4, 23, 202000000), LocalTime.of(18, 6, 25, 204000000)),
                        List.of(LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000),
                                LocalDateTime.of(2026, 10, 22, 18, 6, 25, 204000000)),
                        List.of(now, tomorrow));

                NonBasicListClass v2 = new NonBasicListClass(
                        asList("bar", null),
                        asList(Category.TWO, null),
                        asList(uuid2, null),
                        asList(new BigDecimal("2.000"), null),
                        asList(LocalDate.of(2025, 9, 21), null),
                        asList(LocalTime.of(17, 5, 24, 203000000), null),
                        asList(LocalDateTime.of(2025, 9, 21, 17, 5, 24, 203000000), null),
                        asList(now, null));

                NonBasicListClass v3 = new NonBasicListClass(null, null, null, null, null, null, null, null);

                assertEquals(v1, it.next());
                assertEquals(v2, it.next());
                assertEquals(v3, it.next());
            }

        }

        @Nested
        class OneLevelList {

            @Test
            void objectListsClass() throws IOException {
                var writerTest = new ParquetWriterTest<>(ObjectListsClass.class).withLevel(AnnotatedLevels.ONE);
                writerTest.write(
                        new ObjectListsClass(List.of((byte) 1, (byte) 3), List.of((short) 10, (short) 30),
                                List.of(100, 300), List.of(1000L, 3000L), List.of(10000.0f, 30000.0f),
                                List.of(100000.0, 300000.0), List.of(true, false)),
                        new ObjectListsClass(null, null, null, null, null, null, null));

                var it = new CarpetReader<>(writerTest.getTestFile(), ObjectCustomListsClass.class)
                        .withReadRecordModel(readRecordBasic)
                        .iterator();

                ObjectCustomListsClass v1 = new ObjectCustomListsClass(List.of((byte) 1, (byte) 3),
                        List.of((short) 10, (short) 30),
                        Set.of(100, 300), Set.of(1000L, 3000L), List.of(10000.0f, 30000.0f),
                        List.of(100000.0, 300000.0),
                        List.of(true, false));
                ObjectCustomListsClass v2 = new ObjectCustomListsClass(null, null, null, null, null, null, null);

                ObjectCustomListsClass first = it.next();
                assertEquals(v1, first);
                assertEquals(v2, it.next());

                assertTrue(first.booleanValue() instanceof LinkedList<?>);
                assertTrue(first.integerValue() instanceof TreeSet<?>);
            }

            @Test
            void nonBasicListClass() throws IOException {
                var writerTest = new ParquetWriterTest<>(NonBasicListClass.class)
                        .withLevel(AnnotatedLevels.ONE)
                        .withDecimalConfig(20, 3)
                        .withTimeUnit(TimeUnit.NANOS);
                writerTest.write(
                        new NonBasicListClass(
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

                NonBasicListClass v1 = new NonBasicListClass(
                        List.of("foo", "off"),
                        List.of(Category.ONE, Category.THREE),
                        List.of(uuid1, uuid3),
                        List.of(new BigDecimal("1.000"), new BigDecimal("3.000")),
                        List.of(LocalDate.of(2024, 8, 20), LocalDate.of(2026, 10, 22)),
                        List.of(LocalTime.of(16, 4, 23, 202000000), LocalTime.of(18, 6, 25, 204000000)),
                        List.of(LocalDateTime.of(2024, 8, 20, 16, 4, 23, 202000000),
                                LocalDateTime.of(2026, 10, 22, 18, 6, 25, 204000000)),
                        List.of(now, tomorrow));

                assertEquals(v1, it.next());
            }

        }
    }

    record ChildObject(String id, String code) {
    }

    ReadRecordModelType<ChildObject> readChild = readRecordModel(ChildObject.class)
            .valueObjectType(canonicalConstructor(ChildObject.class))
            .withField("id", STRING)
            .withField("code", STRING);

    @Nested
    class NestedElementsTypes {

        record NestedElements(String id, ChildObject nestedRecord, List<ChildObject> listRecord,
                List<List<ChildObject>> nestedListRecord,
                List<List<List<ChildObject>>> renestedListRecord) {
        }

        ReadRecordModelType<NestedElements> readNestedElements = readRecordModel(NestedElements.class)
                .valueObjectType(canonicalConstructor(NestedElements.class))
                .withField("id", STRING)
                .withField("nestedRecord", readChild)
                .withField("listRecord", LIST.ofType(readChild))
                .withField("nestedListRecord", LIST.ofType(LIST.ofType(readChild)))
                .withField("renestedListRecord", LIST.ofType(LIST.ofType(LIST.ofType(readChild))));

        @Test
        void nestedElementsThreeLevels() throws IOException {

            var file = ParquetReaderTest.getTestFilePath("nestedElementsThreeLevels");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), NestedElements.class)) {
                writer.write(new NestedElements("1",
                        new ChildObject("AB", "AC"),
                        List.of(new ChildObject("BC", "BD")),
                        List.of(List.of(new ChildObject("CD", "CE"))),
                        List.of(List.of(List.of(new ChildObject("DE", "DF"))))));
                writer.write(new NestedElements("2",
                        new ChildObject("DE", "DF"),
                        List.of(new ChildObject("CD", "CE")),
                        List.of(List.of(new ChildObject("BC", "BD"))),
                        List.of(List.of(List.of(new ChildObject("AB", "AC"))))));
                writer.write(new NestedElements("3",
                        null,
                        asList(new ChildObject("AB", "AC"), null),
                        asList(asList(new ChildObject("BC", "BD"), null)),
                        asList(asList(asList(new ChildObject("CD", "CE"), null)))));
                writer.write(new NestedElements("4",
                        null,
                        List.of(),
                        List.of(List.of()),
                        List.of(List.of(List.of()))));
            }

            var carpetReader = new CarpetReader<>(new File(file), NestedElements.class)
                    .withReadRecordModel(readNestedElements);
            var it = carpetReader.iterator();

            NestedElements v1 = new NestedElements("1",
                    new ChildObject("AB", "AC"),
                    List.of(new ChildObject("BC", "BD")),
                    List.of(List.of(new ChildObject("CD", "CE"))),
                    List.of(List.of(List.of(new ChildObject("DE", "DF")))));

            NestedElements v2 = new NestedElements("2",
                    new ChildObject("DE", "DF"),
                    List.of(new ChildObject("CD", "CE")),
                    List.of(List.of(new ChildObject("BC", "BD"))),
                    List.of(List.of(List.of(new ChildObject("AB", "AC")))));

            NestedElements v3 = new NestedElements("3",
                    null,
                    asList(new ChildObject("AB", "AC"), null),
                    asList(asList(new ChildObject("BC", "BD"), null)),
                    asList(asList(asList(new ChildObject("CD", "CE"), null))));

            NestedElements v4 = new NestedElements("4",
                    null,
                    List.of(),
                    List.of(List.of()),
                    List.of(List.of(List.of())));

            assertEquals(v1, it.next());
            assertEquals(v2, it.next());
            assertEquals(v3, it.next());
            assertEquals(v4, it.next());
        }

        @Test
        void nestedElementsTwoLevels() throws IOException {
            var file = ParquetReaderTest.getTestFilePath("nestedElementsTwoLevels");
            try (var writer = new CarpetWriter.Builder<>(new FileSystemOutputFile(new File(file)), NestedElements.class)
                    .withLevelStructure(AnnotatedLevels.TWO)
                    .build()) {
                writer.write(new NestedElements("1",
                        new ChildObject("AB", "AC"),
                        List.of(new ChildObject("BC", "BD")),
                        List.of(List.of(new ChildObject("CD", "CE"))),
                        List.of(List.of(List.of(new ChildObject("DE", "DF"))))));
                writer.write(new NestedElements("2",
                        new ChildObject("DE", "DF"),
                        List.of(new ChildObject("CD", "CE")),
                        List.of(List.of(new ChildObject("BC", "BD"))),
                        List.of(List.of(List.of(new ChildObject("AB", "AC"))))));
                writer.write(new NestedElements("3",
                        null,
                        asList(new ChildObject("AB", "AC")),
                        asList(asList(new ChildObject("BC", "BD"))),
                        asList(asList(asList(new ChildObject("CD", "CE"))))));
                writer.write(new NestedElements("4",
                        null,
                        List.of(),
                        List.of(List.of()),
                        List.of(List.of(List.of()))));
            }

            var carpetReader = new CarpetReader<>(new File(file), NestedElements.class)
                    .withReadRecordModel(readNestedElements);
            var it = carpetReader.iterator();

            NestedElements v1 = new NestedElements("1",
                    new ChildObject("AB", "AC"),
                    List.of(new ChildObject("BC", "BD")),
                    List.of(List.of(new ChildObject("CD", "CE"))),
                    List.of(List.of(List.of(new ChildObject("DE", "DF")))));

            NestedElements v2 = new NestedElements("2",
                    new ChildObject("DE", "DF"),
                    List.of(new ChildObject("CD", "CE")),
                    List.of(List.of(new ChildObject("BC", "BD"))),
                    List.of(List.of(List.of(new ChildObject("AB", "AC")))));

            NestedElements v3 = new NestedElements("3",
                    null,
                    asList(new ChildObject("AB", "AC")),
                    asList(asList(new ChildObject("BC", "BD"))),
                    asList(asList(asList(new ChildObject("CD", "CE")))));

            NestedElements v4 = new NestedElements("4",
                    null,
                    List.of(),
                    List.of(List.of()),
                    List.of(List.of(List.of())));

            assertEquals(v1, it.next());
            assertEquals(v2, it.next());
            assertEquals(v3, it.next());
            assertEquals(v4, it.next());
        }
    }

    @Nested
    class MapElementsTypes {

        record MapElementsAsRecord(Map<String, String> simpleMap,
                Map<String, ChildObject> mapOfRecord,
                Map<String, Map<String, Integer>> nestedMap,
                Map<String, Map<String, Map<String, Integer>>> reNestedMap,
                Map<String, List<String>> mapOfLists,
                List<Map<String, Long>> listOfMaps) {
        }

        ReadRecordModelType<MapElementsAsRecord> readMapElements = readRecordModel(MapElementsAsRecord.class)
                .valueObjectType(canonicalConstructor(MapElementsAsRecord.class))
                .withField("simpleMap", MAP.ofTypes(STRING, STRING))
                .withField("mapOfRecord", MAP.ofTypes(STRING, readChild))
                .withField("nestedMap", MAP.ofTypes(STRING, MAP.ofTypes(STRING, INTEGER)))
                .withField("reNestedMap", MAP.ofTypes(STRING, MAP.ofTypes(STRING, MAP.ofTypes(STRING, INTEGER))))
                .withField("mapOfLists", MAP.ofTypes(STRING, LIST.ofType(STRING)))
                .withField("listOfMaps", LIST.ofType(MAP.ofTypes(STRING, LONG)));

        @Test
        void MapElementsAsRecord() throws IOException {
            var file = ParquetReaderTest.getTestFilePath("MapElementsAsRecord");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)),
                    MapElementsAsRecord.class)) {
                writer.write(new MapElementsAsRecord(
                        Map.of("1", "2", "11", "12"),
                        Map.of("3", new ChildObject("A", "B")),
                        Map.of("4", Map.of("41", 411), "5", Map.of("51", 511)),
                        Map.of("6", Map.of("61", Map.of("612", 612)), "7", Map.of("71", Map.of("712", 712))),
                        Map.of("8", List.of("81", "82"), "9", List.of("91", "92")),
                        List.of(Map.of("10", 10L, "11", 11L), Map.of("12", 12L, "13", 13L))));
                writer.write(new MapElementsAsRecord(
                        Map.of("100", "200"),
                        Map.of("300", new ChildObject("C", "D")),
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

            var carpetReader = new CarpetReader<>(new File(file), MapElementsAsRecord.class)
                    .withReadRecordModel(readMapElements);
            var it = carpetReader.iterator();

            MapElementsAsRecord v1 = new MapElementsAsRecord(
                    Map.of("1", "2", "11", "12"),
                    Map.of("3", new ChildObject("A", "B")),
                    Map.of("4", Map.of("41", 411), "5", Map.of("51", 511)),
                    Map.of("6", Map.of("61", Map.of("612", 612)), "7", Map.of("71", Map.of("712", 712))),
                    Map.of("8", List.of("81", "82"), "9", List.of("91", "92")),
                    List.of(Map.of("10", 10L, "11", 11L), Map.of("12", 12L, "13", 13L)));

            MapElementsAsRecord v2 = new MapElementsAsRecord(
                    Map.of("100", "200"),
                    Map.of("300", new ChildObject("C", "D")),
                    Map.of("400", Map.of()),
                    Map.of("500", Map.of("6100", Map.of())),
                    Map.of("800", List.of()),
                    List.of(Map.of("1000", 1000L, "1100", 1100L), Map.of()));

            MapElementsAsRecord v3 = new MapElementsAsRecord(
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    List.of(Map.of()));

            assertEquals(v1, it.next());
            assertEquals(v2, it.next());
            assertEquals(v3, it.next());
        }

    }

    @Nested
    class VariantTypes {

        @Test
        void variantField() throws IOException {

            record VariantRecord(String name, Variant value) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelVariant");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), VariantRecord.class)) {
                writer.write(new VariantRecord("foo", sampleVariant()));
                writer.write(new VariantRecord("bar", null));
            }

            var readRecord = readRecordModel(VariantRecord.class)
                    .valueObjectType(canonicalConstructor(VariantRecord.class))
                    .withField("name", STRING)
                    .withField("value", VARIANT);

            var it = new CarpetReader<>(new File(file), VariantRecord.class).withReadRecordModel(readRecord).iterator();

            var first = it.next();
            assertEquals("foo", first.name());
            assertSampleVariant(first.value());

            var second = it.next();
            assertEquals("bar", second.name());
            assertNull(second.value());
        }

        @Test
        void listOfVariants() throws IOException {

            record VariantList(String name, List<Variant> values) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelVariantList");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), VariantList.class)) {
                writer.write(new VariantList("foo", List.of(sampleVariant())));
                writer.write(new VariantList("bar", List.of()));
            }

            var readRecord = readRecordModel(VariantList.class)
                    .valueObjectType(canonicalConstructor(VariantList.class))
                    .withField("name", STRING)
                    .withField("values", LIST.ofType(VARIANT));

            var it = new CarpetReader<>(new File(file), VariantList.class).withReadRecordModel(readRecord).iterator();

            var first = it.next();
            assertEquals("foo", first.name());
            assertEquals(1, first.values().size());
            assertSampleVariant(first.values().get(0));

            var second = it.next();
            assertEquals("bar", second.name());
            assertTrue(second.values().isEmpty());
        }

        @Test
        void oneLevelListOfVariants() throws IOException {

            record VariantList(String name, List<Variant> values) {
            }

            var writerTest = new ParquetWriterTest<>(VariantList.class).withLevel(AnnotatedLevels.ONE);
            writerTest.write(new VariantList("foo", List.of(sampleVariant())));

            var readRecord = readRecordModel(VariantList.class)
                    .valueObjectType(canonicalConstructor(VariantList.class))
                    .withField("name", STRING)
                    .withField("values", LIST.ofType(VARIANT));

            var it = new CarpetReader<>(writerTest.getTestFile(), VariantList.class)
                    .withReadRecordModel(readRecord).iterator();

            var first = it.next();
            assertEquals("foo", first.name());
            assertEquals(1, first.values().size());
            assertSampleVariant(first.values().get(0));
        }

        @Test
        void twoLevelListOfVariants() throws IOException {

            record VariantList(String name, List<Variant> values) {
            }

            var writerTest = new ParquetWriterTest<>(VariantList.class).withLevel(AnnotatedLevels.TWO);
            writerTest.write(new VariantList("foo", List.of(sampleVariant())));

            var readRecord = readRecordModel(VariantList.class)
                    .valueObjectType(canonicalConstructor(VariantList.class))
                    .withField("name", STRING)
                    .withField("values", LIST.ofType(VARIANT));

            var it = new CarpetReader<>(writerTest.getTestFile(), VariantList.class)
                    .withReadRecordModel(readRecord).iterator();

            var first = it.next();
            assertEquals("foo", first.name());
            assertEquals(1, first.values().size());
            assertSampleVariant(first.values().get(0));
        }

        @Test
        void mapOfVariants() throws IOException {

            record VariantMap(String name, Map<String, Variant> values) {
            }

            var file = ParquetReaderTest.getTestFilePath("readModelVariantMap");
            try (var writer = new CarpetWriter<>(new FileSystemOutputFile(new File(file)), VariantMap.class)) {
                writer.write(new VariantMap("foo", Map.of("key", sampleVariant())));
                writer.write(new VariantMap("bar", Map.of()));
            }

            var readRecord = readRecordModel(VariantMap.class)
                    .valueObjectType(canonicalConstructor(VariantMap.class))
                    .withField("name", STRING)
                    .withField("values", MAP.ofTypes(STRING, VARIANT));

            var it = new CarpetReader<>(new File(file), VariantMap.class).withReadRecordModel(readRecord).iterator();

            var first = it.next();
            assertEquals("foo", first.name());
            assertSampleVariant(first.values().get("key"));

            var second = it.next();
            assertEquals("bar", second.name());
            assertTrue(second.values().isEmpty());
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

    }

}
