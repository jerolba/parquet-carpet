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
package com.jerolba.carpet.impl.read;

import static com.jerolba.carpet.model.FieldTypes.BIG_DECIMAL;
import static com.jerolba.carpet.model.FieldTypes.BOOLEAN;
import static com.jerolba.carpet.model.FieldTypes.BYTE;
import static com.jerolba.carpet.model.FieldTypes.DOUBLE;
import static com.jerolba.carpet.model.FieldTypes.ENUM;
import static com.jerolba.carpet.model.FieldTypes.FLOAT;
import static com.jerolba.carpet.model.FieldTypes.INTEGER;
import static com.jerolba.carpet.model.FieldTypes.LIST;
import static com.jerolba.carpet.model.FieldTypes.LONG;
import static com.jerolba.carpet.model.FieldTypes.MAP;
import static com.jerolba.carpet.model.FieldTypes.SHORT;
import static com.jerolba.carpet.model.FieldTypes.STRING;
import static com.jerolba.carpet.model.FieldTypes.VARIANT;
import static com.jerolba.carpet.model.FieldTypes.readRecordModel;
import static org.apache.parquet.schema.ConversionPatterns.listOfElements;
import static org.apache.parquet.schema.ConversionPatterns.listType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.bsonType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.enumType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.intType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.jsonType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.mapType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.uuidType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.variantType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REPEATED;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.apache.parquet.schema.Types.buildGroup;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.ConversionPatterns;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation.UUIDLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import com.jerolba.carpet.CarpetMissingColumnException;
import com.jerolba.carpet.RecordTypeConversionException;
import com.jerolba.carpet.annotation.NotNull;
import com.jerolba.carpet.model.FieldTypes;
import com.jerolba.carpet.model.ReadRecordModelType;

/**
 * Replicates SchemaFilterTest, instead of verifying Records, verifies Read
 * Record Models. Records are present in the tests for document which is the
 * equivalent record.
 */
@SuppressWarnings("unused")
class ReadRecordModelSchemaFilterTest {

    private static final String ELEMENT = "element";
    private static final String MAP_VALUE = "value";
    private static final String MAP_KEY = "key";

    private final SchemaValidation defaultReadConfig = new SchemaValidation(true, false, false);
    private final SchemaValidation strictNumericConfig = new SchemaValidation(true, true, false);
    private final SchemaValidation dontFailOnMissingFields = new SchemaValidation(false, false, false);
    private final SchemaValidation failOnNullForPrimitives = new SchemaValidation(true, false, true);

    // Schema validation and projection doesn't care about real class methods and
    // attributes
    class MockEntity {

        private Integer value;

        public MockEntity(Object... args) {
        }

        void setValue(Integer value) {
            this.value = value;
        }

    }

    @Nested
    class FieldInt32Conversion {

        @Test
        void fieldRequired() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "value");
            GroupType groupType = new MessageType("foo", field);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record PrimitiveInteger(int value) {
            }
            var readRecord1 = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", INTEGER.notNull());
            assertEquals(groupType, filter.project(readRecord1, groupType));

            record ObjectInteger(Integer value) {
            }
            var readRecord2 = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", INTEGER);
            assertEquals(groupType, filter.project(readRecord2, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, "value");
            GroupType groupType = new MessageType("foo", field);
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var filterFailOnNotNullable = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);

            record PrimitiveInteger(int value) {
            }
            var readRecord1 = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", INTEGER.notNull());

            assertEquals(groupType, filterDefault.project(readRecord1, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(readRecord1, groupType));

            record ObjectInteger(Integer value) {
            }
            var readRecord2 = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", INTEGER);
            assertEquals(groupType, filterDefault.project(readRecord2, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(readRecord2, groupType));
        }

        @Test
        void castToLongIsSupported() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "value");
            GroupType groupType = new MessageType("foo", field);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record PrimitiveLong(long value) {
            }
            var readRecord1 = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", LONG.notNull());
            assertEquals(groupType, filter.project(readRecord1, groupType));

            record ObjectLong(Long value) {
            }
            var readRecord2 = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", LONG);
            assertEquals(groupType, filter.project(readRecord2, groupType));
        }

        @Test
        void castToShortIsSupportedIfStrictNotActive() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveShort(short value) {
            }
            record ObjectShort(Short value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", SHORT.notNull());
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", SHORT);

            var filterStrict = new ReadRecordModelSchemaFilter(strictNumericConfig);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(primitiveRecord, groupType));
            assertThrows(RecordTypeConversionException.class, () -> filterStrict.project(objectRecord, groupType));

            var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(groupType, filterNonStrict.project(primitiveRecord, groupType));
            assertEquals(groupType, filterNonStrict.project(objectRecord, groupType));
        }

        @Test
        void castToShortIsSupportedWithLogicalTypeInt16() {
            Type field = Types.primitive(PrimitiveTypeName.INT32, REQUIRED)
                    .as(intType(16, true))
                    .named("value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveShort(short value) {
            }
            record ObjectShort(Short value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", SHORT.notNull());
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", SHORT);

            var filterStrict = new ReadRecordModelSchemaFilter(strictNumericConfig);
            assertEquals(groupType, filterStrict.project(primitiveRecord, groupType));
            assertEquals(groupType, filterStrict.project(objectRecord, groupType));

            var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(groupType, filterNonStrict.project(primitiveRecord, groupType));
            assertEquals(groupType, filterNonStrict.project(objectRecord, groupType));
        }

        @Test
        void castToByteIsSupportedIfStrictNotActive() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveByte(byte value) {
            }
            record ObjectByte(Byte value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", BYTE.notNull());
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", BYTE);

            var filterStrict = new ReadRecordModelSchemaFilter(strictNumericConfig);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(primitiveRecord, groupType));
            assertThrows(RecordTypeConversionException.class, () -> filterStrict.project(objectRecord, groupType));

            var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(groupType, filterNonStrict.project(primitiveRecord, groupType));
            assertEquals(groupType, filterNonStrict.project(objectRecord, groupType));
        }

        @Test
        void castToByteIsSupportedWithLogicalTypeInt8() {
            Type field = Types.primitive(PrimitiveTypeName.INT32, REQUIRED)
                    .as(intType(8, true))
                    .named("value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveByte(byte value) {
            }
            record ObjectByte(Byte value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", BYTE.notNull());
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", BYTE);

            var filterStrict = new ReadRecordModelSchemaFilter(strictNumericConfig);
            assertEquals(groupType, filterStrict.project(primitiveRecord, groupType));
            assertEquals(groupType, filterStrict.project(objectRecord, groupType));

            var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(groupType, filterNonStrict.project(primitiveRecord, groupType));
            assertEquals(groupType, filterNonStrict.project(objectRecord, groupType));
        }

    }

    @Nested
    class FieldInt64Conversion {

        @Test
        void fieldRequired() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT64, "value");
            GroupType groupType = new MessageType("foo", field);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record PrimitiveLong(long value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", LONG.notNull());
            assertEquals(groupType, filter.project(primitiveRecord, groupType));

            record ObjectLong(Long value) {
            }
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", LONG);
            assertEquals(groupType, filter.project(objectRecord, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT64, "value");
            GroupType groupType = new MessageType("foo", field);
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var filterFailOnNotNullable = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);

            record PrimitiveLong(long value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", LONG.notNull());
            assertEquals(groupType, filterDefault.project(primitiveRecord, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(primitiveRecord, groupType));

            record ObjectLong(Long value) {
            }
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", LONG);
            assertEquals(groupType, filterDefault.project(primitiveRecord, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(objectRecord, groupType));
        }

        @Test
        void castToIntIsSupportedIfStrictNotActive() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT64, "value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveInt(int value) {
            }
            record ObjectInteger(Integer value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", INTEGER.notNull());
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", INTEGER);

            var filterStrict = new ReadRecordModelSchemaFilter(strictNumericConfig);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(primitiveRecord, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(objectRecord, groupType));

            var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(groupType, filterNonStrict.project(primitiveRecord, groupType));
            assertEquals(groupType, filterNonStrict.project(objectRecord, groupType));
        }

        @Test
        void castToShortIsSupportedIfStrictNotActive() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT64, "value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveShort(short value) {
            }
            record ObjectShort(Short value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", SHORT.notNull());
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", SHORT);

            var filterStrict = new ReadRecordModelSchemaFilter(strictNumericConfig);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(primitiveRecord, groupType));
            assertThrows(RecordTypeConversionException.class, () -> filterStrict.project(objectRecord, groupType));

            var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(groupType, filterNonStrict.project(primitiveRecord, groupType));
            assertEquals(groupType, filterNonStrict.project(objectRecord, groupType));
        }

        @Test
        void castToByteIsSupportedIfStrictNotActive() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT64, "value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveByte(byte value) {
            }
            record ObjectByte(Byte value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", BYTE.notNull());
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", BYTE);

            var filterStrict = new ReadRecordModelSchemaFilter(strictNumericConfig);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(primitiveRecord, groupType));
            assertThrows(RecordTypeConversionException.class, () -> filterStrict.project(objectRecord, groupType));

            var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(groupType, filterNonStrict.project(primitiveRecord, groupType));
            assertEquals(groupType, filterNonStrict.project(objectRecord, groupType));
        }
    }

    @Nested
    class FieldFloatConversion {

        @Test
        void fieldRequired() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.FLOAT, "value");
            GroupType groupType = new MessageType("foo", field);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record PrimitiveFloat(float value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FLOAT.notNull());
            assertEquals(groupType, filter.project(primitiveRecord, groupType));

            record ObjectFloat(Float value) {
            }
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FLOAT);
            assertEquals(groupType, filter.project(objectRecord, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = new PrimitiveType(OPTIONAL, PrimitiveTypeName.FLOAT, "value");
            GroupType groupType = new MessageType("foo", field);
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var filterFailOnNotNullable = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);

            record PrimitiveFloat(float value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FLOAT.notNull());
            assertEquals(groupType, filterDefault.project(primitiveRecord, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(primitiveRecord, groupType));

            record ObjectFloat(Float value) {
            }
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FLOAT);
            assertEquals(groupType, filterDefault.project(objectRecord, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(objectRecord, groupType));
        }

        @Test
        void castToDoubleIsSupported() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.FLOAT, "value");
            GroupType groupType = new MessageType("foo", field);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record PrimitiveDouble(double value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", DOUBLE.notNull());
            assertEquals(groupType, filter.project(primitiveRecord, groupType));

            record ObjectDouble(Double value) {
            }
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", DOUBLE);
            assertEquals(groupType, filter.project(objectRecord, groupType));
        }

    }

    @Nested
    class FieldDoubleConversion {

        @Test
        void fieldRequired() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, "value");
            GroupType groupType = new MessageType("foo", field);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record PrimitiveDouble(double value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", DOUBLE.notNull());
            assertEquals(groupType, filter.project(primitiveRecord, groupType));

            record ObjectDouble(Double value) {
            }
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", DOUBLE);
            assertEquals(groupType, filter.project(objectRecord, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = new PrimitiveType(OPTIONAL, PrimitiveTypeName.DOUBLE, "value");
            GroupType groupType = new MessageType("foo", field);
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var filterFailOnNotNullable = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);

            record PrimitiveDouble(double value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", DOUBLE.notNull());
            assertEquals(groupType, filterDefault.project(primitiveRecord, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(primitiveRecord, groupType));

            record ObjectDouble(Double value) {
            }
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", DOUBLE);
            assertEquals(groupType, filterDefault.project(objectRecord, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(objectRecord, groupType));
        }

        @Test
        void castToFloatIsSupportedIfStrictNotActive() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, "value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveFloat(float value) {
            }
            record ObjectFloat(Float value) {
            }
            var primitiveRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FLOAT.notNull());
            var objectRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FLOAT);

            var filterStrict = new ReadRecordModelSchemaFilter(strictNumericConfig);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(primitiveRecord, groupType));
            assertThrows(RecordTypeConversionException.class, () -> filterStrict.project(objectRecord, groupType));

            var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(groupType, filterNonStrict.project(primitiveRecord, groupType));
            assertEquals(groupType, filterNonStrict.project(objectRecord, groupType));
        }

    }

    @Nested
    class FieldStringConversion {

        @Test
        void fieldRequired() {
            Type field = Types.primitive(BINARY, REQUIRED).as(stringType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record NotNullString(@NotNull String value) {
            }
            var notNullRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", STRING.notNull());
            assertEquals(groupType, filter.project(notNullRecord, groupType));

            record NullableString(String value) {
            }
            var nullableRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", STRING);
            assertEquals(groupType, filter.project(nullableRecord, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var filterFailOnNotNullable = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);

            record NotNullString(@NotNull String value) {
            }
            var notNullRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", STRING.notNull());
            assertEquals(groupType, filterDefault.project(notNullRecord, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(notNullRecord, groupType));

            record NullableString(String value) {
            }
            var nullableRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", STRING);
            assertEquals(groupType, filterDefault.project(nullableRecord, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(nullableRecord, groupType));
        }

        @Test
        void stringFromEnum() {
            Type field = Types.primitive(BINARY, OPTIONAL).as(enumType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record StringObject(String value) {
            }
            var stringFromEnum = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", STRING);
            assertEquals(groupType, filterDefault.project(stringFromEnum, groupType));
        }

    }

    @Nested
    class FieldJsonConversion {

        @Test
        void fieldRequired() {
            Type field = Types.primitive(BINARY, REQUIRED).as(jsonType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record NotNullJson(@NotNull String value) {
            }
            var notNullJson = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", STRING.notNull());
            assertEquals(groupType, filter.project(notNullJson, groupType));

            record NullableJson(String value) {
            }
            var nullableJson = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", STRING);
            assertEquals(groupType, filter.project(nullableJson, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = Types.primitive(BINARY, OPTIONAL).as(jsonType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var filterFailOnNotNullable = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);

            record NotNullJson(@NotNull String value) {
            }
            var notNullJson = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", STRING.notNull());
            assertEquals(groupType, filterDefault.project(notNullJson, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(notNullJson, groupType));

            record NullableJson(String value) {
            }
            var nullableJson = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", STRING);
            assertEquals(groupType, filterDefault.project(nullableJson, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(nullableJson, groupType));
        }

    }

    @Nested
    class FieldBsonConversion {

        @Test
        void fieldRequired() {
            Type field = Types.primitive(BINARY, REQUIRED).as(bsonType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record NotNullBson(@NotNull Binary value) {
            }
            var notNullBson = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FieldTypes.BINARY.asBson().notNull());
            assertEquals(groupType, filter.project(notNullBson, groupType));

            record NullableBson(Binary value) {
            }
            var nullableBson = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FieldTypes.BINARY.asBson());
            assertEquals(groupType, filter.project(nullableBson, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = Types.primitive(BINARY, OPTIONAL).as(bsonType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var filterFailOnNotNullable = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);

            record NotNullBson(@NotNull Binary value) {
            }
            var notNullBson = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FieldTypes.BINARY.asBson().notNull());
            assertEquals(groupType, filterDefault.project(notNullBson, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(notNullBson, groupType));

            record NullableBson(Binary value) {
            }
            var nullableBson = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FieldTypes.BINARY.asBson());
            assertEquals(groupType, filterDefault.project(nullableBson, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(nullableBson, groupType));
        }

    }

    @Nested
    class FieldBinaryConversion {

        @Test
        void fieldRequired() {
            Type field = Types.primitive(BINARY, REQUIRED).named("value");
            GroupType groupType = new MessageType("foo", field);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record NotNullBinary(@NotNull Binary value) {
            }
            var notNullBinary = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FieldTypes.BINARY.notNull());
            assertEquals(groupType, filter.project(notNullBinary, groupType));

            record NullableBinary(Binary value) {
            }
            var nullableBinary = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FieldTypes.BINARY);
            assertEquals(groupType, filter.project(nullableBinary, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = Types.primitive(BINARY, OPTIONAL).named("value");
            GroupType groupType = new MessageType("foo", field);
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var filterFailOnNotNullable = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);

            record NotNullBinary(@NotNull Binary value) {
            }
            var notNullBinary = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FieldTypes.BINARY.notNull());
            assertEquals(groupType, filterDefault.project(notNullBinary, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(notNullBinary, groupType));

            record NullableBinary(Binary value) {
            }
            var nullableBinary = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FieldTypes.BINARY);
            assertEquals(groupType, filterDefault.project(nullableBinary, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(nullableBinary, groupType));
        }

    }

    @Nested
    class FieldUuidConversion {

        @Test
        void fieldRequired() {
            Type field = Types.primitive(FIXED_LEN_BYTE_ARRAY, REQUIRED).as(uuidType())
                    .length(UUIDLogicalTypeAnnotation.BYTES)
                    .named("value");
            GroupType groupType = new MessageType("foo", field);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record NotNullUuid(@NotNull UUID value) {
            }
            var notNullRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FieldTypes.UUID.notNull());
            assertEquals(groupType, filter.project(notNullRecord, groupType));

            record NullableUuid(UUID value) {
            }
            var nullableRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FieldTypes.UUID);
            assertEquals(groupType, filter.project(nullableRecord, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = Types.primitive(FIXED_LEN_BYTE_ARRAY, OPTIONAL).as(uuidType())
                    .length(UUIDLogicalTypeAnnotation.BYTES)
                    .named("value");
            GroupType groupType = new MessageType("foo", field);
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var filterFailOnNotNullable = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);

            record NotNullUuid(@NotNull UUID value) {
            }
            var notNullRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FieldTypes.UUID.notNull());
            assertEquals(groupType, filterDefault.project(notNullRecord, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(notNullRecord, groupType));

            record NullableUuid(UUID value) {
            }
            var nullableRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", FieldTypes.UUID);
            assertEquals(groupType, filterDefault.project(nullableRecord, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(nullableRecord, groupType));
        }

        @Test
        void castToStringIsSupported() {
            Type field = Types.primitive(FIXED_LEN_BYTE_ARRAY, OPTIONAL).as(uuidType())
                    .length(UUIDLogicalTypeAnnotation.BYTES)
                    .named("value");
            GroupType groupType = new MessageType("foo", field);
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var filterFailOnNotNullable = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);

            record NullableString(String value) {
            }
            var nullableRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", STRING);
            assertEquals(groupType, filterDefault.project(nullableRecord, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(nullableRecord, groupType));
        }
    }

    @Nested
    class FieldEnumConversion {

        enum Category {
            one, two
        }

        @Test
        void fieldRequired() {
            Type field = Types.primitive(BINARY, REQUIRED).as(enumType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record NotNullEnum(@NotNull Category value) {
            }
            var notNullRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", ENUM.notNull().ofType(Category.class));
            assertEquals(groupType, filter.project(notNullRecord, groupType));

            record NullableEnum(Category value) {
            }
            var nullableRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", ENUM.notNull().ofType(Category.class));
            assertEquals(groupType, filter.project(nullableRecord, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = Types.primitive(BINARY, OPTIONAL).as(enumType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var filterFailOnNotNullable = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);

            record NotNullEnum(@NotNull Category value) {
            }
            var notNullRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", ENUM.notNull().ofType(Category.class));
            assertEquals(groupType, filterDefault.project(notNullRecord, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(notNullRecord, groupType));

            record NullableEnum(Category value) {
            }
            var nullableRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", ENUM.ofType(Category.class));
            assertEquals(groupType, filterDefault.project(nullableRecord, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(nullableRecord, groupType));
        }

        @Test
        void castToStringIsSupported() {
            Type field = Types.primitive(BINARY, REQUIRED).as(enumType()).named("value");
            GroupType groupType = new MessageType("foo", field);

            record CastToString(String value) {
            }
            var stringRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", STRING);

            var filterStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(groupType, filterStrict.project(stringRecord, groupType));
        }

        @Test
        void stringCastToEnumIsSupported() {
            Type field = Types.primitive(BINARY, REQUIRED).as(stringType()).named("value");
            GroupType groupType = new MessageType("foo", field);

            record CastToEnum(Category value) {
            }
            var enumRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", ENUM.notNull().ofType(Category.class));

            var filterStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(groupType, filterStrict.project(enumRecord, groupType));
        }

    }

    @Nested
    class ParquetFieldsMatchingRecordFields {

        @Test
        void fieldsMatch() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type field2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", field1, field2);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record AllPresent(String name, int age) {
            }
            var allRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("name", STRING)
                    .withField("age", INTEGER.notNull());

            assertEquals(groupType, filter.project(allRecord, groupType));
        }

        @Test
        void ifSchemaHasMoreFieldsThanNeededAreFilteredInProjection() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type field2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", field1, field2);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record OnlyName(String name) {
            }
            var nameRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("name", STRING);
            GroupType expectedName = new MessageType("foo", field1);
            assertEquals(expectedName, filter.project(nameRecord, groupType));

            record OnlyAge(int age) {
            }
            var ageRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("age", INTEGER.notNull());

            GroupType expectedAge = new MessageType("foo", field2);
            assertEquals(expectedAge, filter.project(ageRecord, groupType));
        }

        @Test
        void ifSchemaHasLessFieldsThanNeededProjectionFails() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type field2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", field1, field2);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            record MoreThanExisting(String name, int age, boolean active) {
            }
            var moreFieldsRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("name", STRING)
                    .withField("age", INTEGER.notNull())
                    .withField("active", BOOLEAN.notNull());

            assertThrows(CarpetMissingColumnException.class, () -> filter.project(moreFieldsRecord, groupType));
        }

        @Test
        void ifSchemaHasLessFieldsThanNeededButSupportsItFieldsAreNulled() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type field2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", field1, field2);

            record MoreThanExisting(String name, int age, boolean active) {
            }
            var moreFieldsRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("name", STRING)
                    .withField("age", INTEGER.notNull())
                    .withField("active", BOOLEAN.notNull());

            var filter = new ReadRecordModelSchemaFilter(dontFailOnMissingFields);
            GroupType expectedAge = new MessageType("foo", field1, field2);
            assertEquals(expectedAge, filter.project(moreFieldsRecord, groupType));
        }

    }

    @Nested
    class Composite {

        @Test
        void compositeChild() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type childField1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type childField2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType childGroupType = new GroupType(OPTIONAL, "child", childField1, childField2);
            GroupType groupType = new MessageType("foo", field1, childGroupType);

            record Child(String id, int age) {
            }
            record CompositeMain(String name, Child child) {
            }
            var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("age", INTEGER.notNull());
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("name", STRING)
                    .withField("child", childRecord);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(groupType, filter.project(mainRecord, groupType));
        }

        @Test
        void ifSchemaHasMoreFieldsThanNeededAreFilteredInProjection() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type childField1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type childField2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            Type childField3 = new PrimitiveType(REQUIRED, PrimitiveTypeName.BOOLEAN, "active");
            GroupType childGroupType = new GroupType(OPTIONAL, "child", childField1, childField2, childField3);
            GroupType groupType = new MessageType("foo", field1, childGroupType);

            record Child(String id, int age) {
            }
            record CompositeMain(String name, Child child) {
            }
            var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("age", INTEGER.notNull());
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("name", STRING)
                    .withField("child", childRecord);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

            GroupType expectedChildGroupType = new GroupType(OPTIONAL, "child", childField1, childField2);
            GroupType expectedGroup = new MessageType("foo", field1, expectedChildGroupType);
            assertEquals(expectedGroup, filter.project(mainRecord, groupType));
        }

        @Test
        void ifSchemaHasLessFieldsThanNeededProjectionFails() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type childField1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type childField2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            Type childField3 = new PrimitiveType(REQUIRED, PrimitiveTypeName.BOOLEAN, "active");
            GroupType childGroupType = new GroupType(OPTIONAL, "child", childField1, childField2,
                    childField3);
            GroupType groupType = new MessageType("foo", field1, childGroupType);

            record Child(String id, int age, boolean active, double amount) {
            }
            record CompositeMain(String name, Child child) {
            }
            var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("age", INTEGER.notNull())
                    .withField("amount", DOUBLE.notNull());
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("name", STRING)
                    .withField("child", childRecord);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(CarpetMissingColumnException.class, () -> filter.project(mainRecord, groupType));
        }

        @Test
        void ifSchemaHasLessFieldsThanNeededButSupportsItFieldsAreNulled() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type childField1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type childField2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            Type childField3 = new PrimitiveType(REQUIRED, PrimitiveTypeName.BOOLEAN, "active");
            GroupType childGroupType = new GroupType(OPTIONAL, "child", childField1, childField2, childField3);
            GroupType groupType = new MessageType("foo", field1, childGroupType);

            record Child(String id, int age, boolean active, double amount) {
            }
            record CompositeMain(String name, Child child) {
            }
            var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("age", INTEGER.notNull())
                    .withField("active", BOOLEAN.notNull())
                    .withField("amount", DOUBLE.notNull());
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("name", STRING)
                    .withField("child", childRecord);

            var filter = new ReadRecordModelSchemaFilter(dontFailOnMissingFields);

            assertEquals(groupType, filter.project(mainRecord, groupType));
        }
    }

    @Nested
    class SimpleClassesAreNotSupported {

        @Test
        void bigDecimalIsNotSupported() {
            Type field1 = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, "value");
            GroupType groupType = new MessageType("foo", field1);

            record BigDecimalRecord(BigDecimal value) {
            }
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", BIG_DECIMAL);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(mainRecord, groupType));
        }

        @Test
        void groupColumnMappedToSimpleTypeNamesColumnAndType() {
            Type child = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "id");
            GroupType group = buildGroup(OPTIONAL).addField(child).named("value");
            GroupType groupType = new MessageType("foo", group);

            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", STRING);
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(mainRecord, groupType));
            assertTrue(exception.getMessage().contains("'value'"), exception.getMessage());
            assertTrue(exception.getMessage().contains(MockEntity.class.getName()), exception.getMessage());
            assertTrue(exception.getMessage().contains(String.class.getName()), exception.getMessage());
            assertFalse(exception.getMessage().contains("Java Record"), exception.getMessage());
        }

    }

    @Nested
    class Collections {

        Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
        Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
        Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
        Type fieldActive = new PrimitiveType(REQUIRED, PrimitiveTypeName.BOOLEAN, "active");

        @Nested
        class OneLevelCollection {

            @Test
            void integerCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, "ids");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Integer> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(INTEGER));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void shortCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, "ids");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Short> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(SHORT));

                var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(mainRecord, groupType));

                var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
            }

            @Test
            void byteCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, "ids");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Byte> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(BYTE));

                var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(mainRecord, groupType));

                var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
            }

            @Test
            void longCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT64, "ids");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Long> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(LONG));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void floatCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.FLOAT, "values");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Float> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(FLOAT));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void floatFromDoubleCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.DOUBLE, "values");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Float> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(FLOAT));

                var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(mainRecord, groupType));

                var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
            }

            @Test
            void doubleCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.DOUBLE, "values");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Double> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(DOUBLE));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void stringCollection() {
                Type repeated = Types.primitive(BINARY, REPEATED).as(stringType()).named("ids");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<String> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(STRING));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            enum Category {
                one, two
            }

            @Test
            void enumCollection() {
                Type repeated = Types.primitive(BINARY, REPEATED).as(enumType()).named("categories");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Category> categories) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("categories", LIST.ofType(ENUM.notNull().ofType(Category.class)));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void enumToStringCollection() {
                Type repeated = Types.primitive(BINARY, REPEATED).as(enumType()).named("categories");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<String> categories) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("categories", LIST.ofType(STRING));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void compositeCollection() {
                GroupType repeated = new GroupType(REPEATED, "child", fieldId, fieldAge);
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record Child(String id, int age) {
                }
                record LevelOneComposite(String name, List<Child> child) {
                }
                var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", STRING)
                        .withField("age", INTEGER.notNull());
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("child", LIST.ofType(childRecord));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void compositeCollectionMatchFields() {
                GroupType repeated = new GroupType(REPEATED, "child", fieldId, fieldAge, fieldActive);
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record Child(String id, int age) {
                }
                record LevelOneComposite(String name, List<Child> child) {
                }
                var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", STRING)
                        .withField("age", INTEGER.notNull());
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("child", LIST.ofType(childRecord));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                GroupType repeatedExoected = new GroupType(REPEATED, "child", fieldId, fieldAge);
                GroupType groupTypeExpected = new MessageType("foo", fieldName, repeatedExoected);
                assertEquals(groupTypeExpected, filter.project(mainRecord, groupType));
            }

            @Test
            void nestedCollectionsAreNotSupported() {
                GroupType repeatedChild = new GroupType(REPEATED, "nested", fieldId, fieldAge);
                GroupType repeated = new GroupType(REPEATED, "list", repeatedChild);
                GroupType groupType = new MessageType("foo", fieldName, repeated);
                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                record Child(String id, int age) {
                }
                record NestedCollections(String name, List<List<Child>> list) {
                }
                var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", STRING)
                        .withField("age", INTEGER.notNull());
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("list", LIST.ofType(LIST.ofType(childRecord)));

                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(mainRecord, groupType));

                record Nested(List<Child> nested) {
                }
                record ValidLevelOneComposite(String name, List<Nested> list) {
                }
                var nestedRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("nested", LIST.ofType(childRecord));
                var validNestedRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("list", LIST.ofType(nestedRecord));

                assertEquals(groupType, filter.project(validNestedRecord, groupType));
            }

            @Test
            void collectionCanBeFiltered() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, "ids");
                GroupType groupType = new MessageType("foo", fieldName, fieldActive, fieldId, repeated);

                record LevelOnePrimitive(String id, String name, boolean active) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", STRING)
                        .withField("name", STRING)
                        .withField("active", BOOLEAN.notNull());

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                GroupType expected = new MessageType("foo", fieldName, fieldActive, fieldId);
                assertEquals(expected, filter.project(mainRecord, groupType));
            }
        }

        @Nested
        @SuppressWarnings("deprecation")
        class TwoLevelCollection {

            @Test
            void integerCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listType(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Integer> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(INTEGER));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void shortCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listType(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Short> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(SHORT));

                var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(mainRecord, groupType));

                var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
            }

            @Test
            void byteCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listType(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Byte> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(BYTE));

                var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(mainRecord, groupType));

                var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
            }

            @Test
            void longCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT64, ELEMENT);
                GroupType listType = listType(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Long> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(LONG));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void floatCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.FLOAT, ELEMENT);
                GroupType listType = listType(OPTIONAL, "values", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Float> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(FLOAT));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void floatFromDoubleCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.DOUBLE, ELEMENT);
                GroupType listType = listType(OPTIONAL, "values", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Float> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(FLOAT));

                var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(mainRecord, groupType));

                var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
            }

            @Test
            void doubleCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.DOUBLE, ELEMENT);
                GroupType listType = listType(OPTIONAL, "values", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Double> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(DOUBLE));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void stringCollection() {
                Type repeated = Types.primitive(BINARY, REPEATED).as(stringType()).named(ELEMENT);
                GroupType listType = listType(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelOnePrimitive(String name, List<String> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(STRING));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            enum Category {
                one, two
            }

            @Test
            void enumCollection() {
                Type repeated = Types.primitive(BINARY, REPEATED).as(enumType()).named(ELEMENT);
                GroupType listType = listType(OPTIONAL, "categories", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelOnePrimitive(String name, List<Category> categories) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("categories", LIST.ofType(ENUM.notNull().ofType(Category.class)));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void enumToStringCollection() {
                Type repeated = Types.primitive(BINARY, REPEATED).as(enumType()).named(ELEMENT);
                GroupType listType = listType(OPTIONAL, "categories", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<String> categories) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("categories", LIST.ofType(STRING));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void compositeCollection() {
                GroupType repeated = new GroupType(REPEATED, "child", fieldId, fieldAge);
                GroupType listType = listType(OPTIONAL, "child", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record Child(String id, int age) {
                }
                record LevelTwoComposite(String name, List<Child> child) {
                }
                var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", STRING)
                        .withField("age", INTEGER.notNull());
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("child", LIST.ofType(childRecord));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void compositeCollectionMatchFields() {
                GroupType repeated = new GroupType(REPEATED, "child", fieldId, fieldAge, fieldActive);
                GroupType listType = listType(OPTIONAL, "child", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record Child(String id, int age) {
                }
                record LevelTwoComposite(String name, List<Child> child) {
                }
                var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", STRING)
                        .withField("age", INTEGER.notNull());
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("child", LIST.ofType(childRecord));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                GroupType repeatedExpected = new GroupType(REPEATED, "child", fieldId, fieldAge);
                GroupType listTypeExpected = listType(OPTIONAL, "child", repeatedExpected);
                GroupType groupTypeExpected = new MessageType("foo", fieldName, listTypeExpected);
                assertEquals(groupTypeExpected, filter.project(mainRecord, groupType));
            }

            @Test
            void nestedCollectionsWithPrimitivesAreSupported() {
                Type repeatedChild = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listType(REPEATED, ELEMENT, repeatedChild);
                GroupType repeated = listType(OPTIONAL, "values", listType);
                GroupType groupType = new MessageType("foo", fieldName, repeated);
                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                record NestedCollections(String name, List<List<Integer>> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(LIST.ofType(INTEGER)));

                assertEquals(groupType, filter.project(mainRecord, groupType));

                record Nested(List<Integer> nested) {
                }
                record ValidLevelTwoComposite(String name, List<Nested> list) {
                }
                var nesteRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("nested", LIST.ofType(INTEGER));
                var mainNestedRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("list", LIST.ofType(nesteRecord));
                assertThrows(CarpetMissingColumnException.class,
                        () -> filter.project(mainNestedRecord, groupType));
            }

            @Test
            void nestedCollectionsWithGroupAreSupported() {
                GroupType repeatedChild = new GroupType(REPEATED, ELEMENT, fieldId, fieldAge);
                GroupType listType = listType(REPEATED, ELEMENT, repeatedChild);
                GroupType repeated = listType(OPTIONAL, "values", listType);
                GroupType groupType = new MessageType("foo", fieldName, repeated);
                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                record Child(String id, int age) {
                }
                record NestedCollections(String name, List<List<Child>> values) {
                }
                var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", STRING)
                        .withField("age", INTEGER.notNull());
                var nestedCollectionsRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(LIST.ofType(childRecord)));

                assertEquals(groupType, filter.project(nestedCollectionsRecord, groupType));

                record Nested(List<Child> nested) {
                }
                record ValidLevelTwoComposite(String name, List<Nested> list) {
                }
                var nesteRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("nested", LIST.ofType(INTEGER));
                var nestedWrongRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("list", LIST.ofType(nesteRecord));

                assertThrows(CarpetMissingColumnException.class,
                        () -> filter.project(nestedWrongRecord, groupType));
            }

            @Test
            void collectionCanBeFiltered() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listType(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, fieldActive, fieldId, listType);

                record LevelTwoPrimitive(String id, String name, boolean active) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", STRING)
                        .withField("name", STRING)
                        .withField("active", BOOLEAN.notNull());

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                GroupType expected = new MessageType("foo", fieldName, fieldActive, fieldId);
                assertEquals(expected, filter.project(mainRecord, groupType));
            }

            @Test
            void nestedMapsAreSupported() {
                Type key = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
                Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                Type mapType = Types.map(REPEATED).key(key).value(value).named(ELEMENT);
                GroupType repeated = listType(OPTIONAL, "values", mapType);
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                record NestedMap(String name, List<Map<String, Integer>> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(MAP.ofTypes(STRING, INTEGER)));
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }
        }

        @Nested
        class ThreeLevelCollection {

            @Test
            void integerCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Integer> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(INTEGER));
                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void shortCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Short> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(SHORT));

                var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(mainRecord, groupType));

                var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
            }

            @Test
            void byteCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Byte> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(BYTE));
                var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(mainRecord, groupType));

                var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
            }

            @Test
            void longCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT64, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Long> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(LONG));
                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void floatCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.FLOAT, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "values", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Float> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(FLOAT));
                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void floatFromDoubleCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.DOUBLE, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "values", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Float> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(FLOAT));

                var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(mainRecord, groupType));

                var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
            }

            @Test
            void doubleCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.DOUBLE, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "values", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Double> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(DOUBLE));
                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void stringCollection() {
                Type repeated = Types.primitive(BINARY, OPTIONAL).as(stringType()).named(ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<String> ids) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(STRING));
                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            enum Category {
                one, two
            }

            @Test
            void enumCollection() {
                Type repeated = Types.primitive(BINARY, OPTIONAL).as(enumType()).named(ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "categories", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Category> categories) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("categories", LIST.ofType(ENUM.notNull().ofType(Category.class)));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void enumToStringCollection() {
                Type repeated = Types.primitive(BINARY, OPTIONAL).as(enumType()).named(ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "categories", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<String> categories) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("categories", LIST.ofType(STRING));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void compositeCollection() {
                GroupType repeated = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                GroupType listType = listOfElements(OPTIONAL, "child", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record Child(String id, int age) {
                }
                record LevelThreeComposite(String name, List<Child> child) {
                }
                var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", STRING)
                        .withField("age", INTEGER.notNull());
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("child", LIST.ofType(childRecord));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                assertEquals(groupType, filter.project(mainRecord, groupType));
            }

            @Test
            void compositeCollectionMatchFields() {
                GroupType repeated = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge, fieldActive);
                GroupType listType = listOfElements(OPTIONAL, "child", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record Child(String id, int age) {
                }
                record LevelThreeComposite(String name, List<Child> child) {
                }
                var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", STRING)
                        .withField("age", INTEGER.notNull());
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("child", LIST.ofType(childRecord));

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                GroupType repeatedExpected = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                GroupType listTypeExpected = listOfElements(OPTIONAL, "child", repeatedExpected);
                GroupType groupTypeExpected = new MessageType("foo", fieldName, listTypeExpected);
                assertEquals(groupTypeExpected, filter.project(mainRecord, groupType));
            }

            @Test
            void nestedCollectionsWithPrimitivesAreSupported() {
                Type repeatedChild = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listOfElements(REPEATED, ELEMENT, repeatedChild);
                GroupType repeated = listOfElements(OPTIONAL, "values", listType);
                GroupType groupType = new MessageType("foo", fieldName, repeated);
                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                record NestedCollections(String name, List<List<Integer>> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(LIST.ofType(INTEGER)));
                assertEquals(groupType, filter.project(mainRecord, groupType));

                record Nested(List<Integer> nested) {
                }
                record ValidLevelThreeComposite(String name, List<Nested> list) {
                }
                var nesteRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("nested", LIST.ofType(INTEGER));
                var mainNestedRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("list", LIST.ofType(nesteRecord));

                assertThrows(CarpetMissingColumnException.class,
                        () -> filter.project(mainNestedRecord, groupType));
            }

            @Test
            void nestedCollectionsWithGroupAreSupported() {
                GroupType repeatedChild = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                GroupType listType = listOfElements(REPEATED, ELEMENT, repeatedChild);
                GroupType repeated = listOfElements(OPTIONAL, "values", listType);
                GroupType groupType = new MessageType("foo", fieldName, repeated);
                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                record Child(String id, int age) {
                }
                record NestedCollections(String name, List<List<Child>> values) {
                }
                var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", STRING)
                        .withField("age", INTEGER.notNull());
                var nestedCollectionsRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(LIST.ofType(childRecord)));
                assertEquals(groupType, filter.project(nestedCollectionsRecord, groupType));

                record Nested(List<Child> nested) {
                }
                record ValidLevelThreeComposite(String name, List<Nested> values) {
                }
                var nesteRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("nested", LIST.ofType(INTEGER));
                var nestedWrongRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("list", LIST.ofType(nesteRecord));

                assertThrows(CarpetMissingColumnException.class,
                        () -> filter.project(nestedWrongRecord, groupType));
            }

            @Test
            void collectionCanBeFiltered() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldActive, listType);

                record LevelThreePrimitive(String id, String name, boolean active) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", STRING)
                        .withField("name", STRING)
                        .withField("active", BOOLEAN.notNull());

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                GroupType expected = new MessageType("foo", fieldName, fieldId, fieldActive);
                assertEquals(expected, filter.project(mainRecord, groupType));
            }

            @Test
            void nestedMapsAreSupported() {
                Type key = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
                Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                Type mapType = Types.map(REPEATED).key(key).value(value).named(ELEMENT);
                GroupType repeated = listOfElements(OPTIONAL, "values", mapType);
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                record NestedMap(String name, List<Map<String, Integer>> values) {
                }
                var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("values", LIST.ofType(MAP.ofTypes(STRING, INTEGER)));

                assertEquals(groupType, filter.project(mainRecord, groupType));
            }
        }

    }

    @Nested
    class Maps {

        Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
        Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
        Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
        Type fieldActive = new PrimitiveType(REQUIRED, PrimitiveTypeName.BOOLEAN, "active");

        @Nested
        class WellFormedMap {

            @Nested
            class StringKey {

                Type mapKey = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);

                @Test
                void integerValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Integer> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(STRING, INTEGER));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void shortValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Short> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(STRING, SHORT));

                    var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(mainRecord, groupType));

                    var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
                }

                @Test
                void byteValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Byte> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(STRING, BYTE));

                    var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(mainRecord, groupType));

                    var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
                }

                @Test
                void longValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT64, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Long> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(STRING, LONG));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void floatValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.FLOAT, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Float> values) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("values", MAP.ofTypes(STRING, FLOAT));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void floatFromDoubleValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.DOUBLE, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Float> values) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("values", MAP.ofTypes(STRING, FLOAT));

                    var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(mainRecord, groupType));

                    var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
                }

                @Test
                void doubleValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.DOUBLE, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Double> values) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("values", MAP.ofTypes(STRING, DOUBLE));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void stringValue() {
                    Type value = Types.primitive(BINARY, OPTIONAL).as(stringType()).named(MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, String> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(STRING, STRING));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                enum Category {
                    one, two
                }

                @Test
                void enumValue() {
                    Type value = Types.primitive(BINARY, OPTIONAL).as(enumType()).named(MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("categories");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Category> categories) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("categories", MAP.ofTypes(STRING, ENUM.notNull().ofType(Category.class)));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void enumToStringValue() {
                    Type value = Types.primitive(BINARY, OPTIONAL).as(enumType()).named(MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("categories");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, String> categories) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("categories", MAP.ofTypes(STRING, STRING));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void compositeValue() {
                    Type value = new GroupType(OPTIONAL, MAP_VALUE, fieldId, fieldAge);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("child");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record Child(String id, int age) {
                    }
                    record MapValueComposite(String name, Map<String, Child> child) {
                    }
                    var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("id", STRING)
                            .withField("age", INTEGER.notNull());
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("child", MAP.ofTypes(STRING, childRecord));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void compositeValueMatchFields() {
                    Type value = new GroupType(OPTIONAL, MAP_VALUE, fieldId, fieldAge, fieldActive);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("child");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record Child(String id, int age) {
                    }
                    record MapValueComposite(String name, Map<String, Child> child) {
                    }
                    var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("id", STRING)
                            .withField("age", INTEGER.notNull());
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("child", MAP.ofTypes(STRING, childRecord));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                    Type valueExpected = new GroupType(OPTIONAL, MAP_VALUE, fieldId, fieldAge);
                    Type mapTypeExpected = Types.map(OPTIONAL).key(mapKey).value(valueExpected)
                            .named("child");
                    GroupType groupTypeExpected = new MessageType("foo", fieldName, mapTypeExpected);
                    assertEquals(groupTypeExpected, filter.project(mainRecord, groupType));
                }

                @Test
                void nestedMapValueWithPrimitivesAreSupported() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type innerMapType = Types.map(OPTIONAL).key(mapKey).value(value).named(MAP_VALUE);
                    Type firstMapType = Types.map(OPTIONAL).key(mapKey).value(innerMapType).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                    record NestedMaps(String name, Map<String, Map<String, Integer>> values) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("values", MAP.ofTypes(STRING, MAP.ofTypes(STRING, INTEGER)));

                    assertEquals(groupType, filter.project(mainRecord, groupType));

                    record Nested(Map<String, Integer> nested) {
                    }
                    record InvalidNestedComposite(String name, Map<String, Nested> list) {
                    }
                    var nestedRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("nested", MAP.ofTypes(STRING, INTEGER));
                    var invalidMainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("list", MAP.ofTypes(STRING, nestedRecord));
                    assertThrows(CarpetMissingColumnException.class,
                            () -> filter.project(invalidMainRecord, groupType));
                }

                @Test
                void nestedMapValueWithGroupAreSupported() {
                    GroupType groupChild = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                    GroupType innerMapType = Types.map(OPTIONAL).key(mapKey).value(groupChild).named(MAP_VALUE);
                    GroupType firstMapType = Types.map(OPTIONAL).key(mapKey).value(innerMapType).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);
                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                    record Child(String id, int age) {
                    }
                    record NestedMaps(String name, Map<String, Map<String, Child>> values) {
                    }
                    var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("id", STRING)
                            .withField("age", INTEGER.notNull());
                    var nestedMapRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("values", MAP.ofTypes(STRING, MAP.ofTypes(STRING, childRecord)));

                    assertEquals(groupType, filter.project(nestedMapRecord, groupType));

                    record Nested(Map<String, Child> nested) {
                    }
                    record InvalidNestedComposite(String name, Map<String, Nested> list) {
                    }
                    var nestedRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("nested", MAP.ofTypes(STRING, childRecord));
                    var invalidNestedMapRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("list", MAP.ofTypes(STRING, nestedRecord));
                    assertThrows(CarpetMissingColumnException.class,
                            () -> filter.project(invalidNestedMapRecord, groupType));
                }

                @Test
                void nestedMapValueWithGroupMatching() {
                    GroupType groupChild = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge, fieldActive);
                    GroupType innerMapType = Types.map(OPTIONAL).key(mapKey).value(groupChild).named(MAP_VALUE);
                    GroupType firstMapType = Types.map(OPTIONAL).key(mapKey).value(innerMapType).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);
                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                    record Child(String id, int age) {
                    }
                    record NestedMaps(String name, Map<String, Map<String, Child>> values) {
                    }
                    var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("id", STRING)
                            .withField("age", INTEGER.notNull());
                    var nestedMapRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("values", MAP.ofTypes(STRING, MAP.ofTypes(STRING, childRecord)));

                    GroupType expectedGroupChild = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                    GroupType expectedInnerMapType = Types.map(OPTIONAL).key(mapKey).value(expectedGroupChild)
                            .named(MAP_VALUE);
                    GroupType expectedFirstMapType = Types.map(OPTIONAL).key(mapKey).value(expectedInnerMapType)
                            .named("values");
                    GroupType expectedGroupType = new MessageType("foo", fieldName, expectedFirstMapType);
                    assertEquals(expectedGroupType, filter.project(nestedMapRecord, groupType));
                }

                @Test
                void nestedCollectionValueWithPrimitivesAreSupported() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                    GroupType innerListType = listOfElements(REPEATED, MAP_VALUE, value);
                    Type firstMapType = Types.map(OPTIONAL).key(mapKey).value(innerListType).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                    record NestedList(String name, Map<String, List<Integer>> values) {
                    }
                    var nestedListRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("values", MAP.ofTypes(STRING, LIST.ofType(INTEGER)));

                    assertEquals(groupType, filter.project(nestedListRecord, groupType));

                    record Nested(List<Integer> nested) {
                    }
                    record InvalidNestedComposite(String name, Map<String, Nested> list) {
                    }
                    var nestedRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("values", LIST.ofType(INTEGER));
                    var invalidNestedListRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("list", MAP.ofTypes(STRING, nestedRecord));
                    assertThrows(CarpetMissingColumnException.class,
                            () -> filter.project(invalidNestedListRecord, groupType));
                }

                @Test
                void nestedCollectionValueWithGroupAreSupported() {
                    GroupType value = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                    GroupType innerListType = listOfElements(REPEATED, MAP_VALUE, value);
                    Type firstMapType = Types.map(OPTIONAL).key(mapKey).value(innerListType).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                    record Child(String id, int age) {
                    }
                    record NestedList(String name, Map<String, List<Child>> values) {
                    }
                    var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("id", STRING)
                            .withField("age", INTEGER.notNull());
                    var nestedListRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("values", MAP.ofTypes(STRING, LIST.ofType(childRecord)));

                    assertEquals(groupType, filter.project(nestedListRecord, groupType));

                    record Nested(Map<String, List<Child>> nested) {
                    }
                    record InvalidNestedComposite(String name, Map<String, Nested> list) {
                    }
                    var nestedRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("nested", MAP.ofTypes(STRING, LIST.ofType(childRecord)));
                    var invalidNestedRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("values", MAP.ofTypes(STRING, nestedRecord));
                    assertThrows(CarpetMissingColumnException.class,
                            () -> filter.project(invalidNestedRecord, groupType));
                }

                @Test
                void nestedCollectionValueWithGroupMatching() {
                    GroupType value = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge, fieldActive);
                    GroupType innerListType = listOfElements(REPEATED, MAP_VALUE, value);
                    Type firstMapType = Types.map(OPTIONAL).key(mapKey).value(innerListType).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                    record Child(String id, int age) {
                    }
                    record NestedList(String name, Map<String, List<Child>> values) {
                    }
                    var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("id", STRING)
                            .withField("age", INTEGER.notNull());
                    var nestedListRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("values", MAP.ofTypes(STRING, LIST.ofType(childRecord)));

                    GroupType expectedValue = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                    GroupType expectedInnerListType = listOfElements(REPEATED, MAP_VALUE, expectedValue);
                    Type expectedFirstMapType = Types.map(OPTIONAL).key(mapKey).value(expectedInnerListType)
                            .named("values");
                    GroupType expectedGroupType = new MessageType("foo", fieldName, expectedFirstMapType);
                    assertEquals(expectedGroupType, filter.project(nestedListRecord, groupType));
                }

                @Test
                void mapCanBeFiltered() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, fieldActive, mapType);

                    record MapFiltered(String name, boolean active) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("active", BOOLEAN.notNull());

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                    GroupType expected = new MessageType("foo", fieldName, fieldActive);
                    assertEquals(expected, filter.project(mainRecord, groupType));
                }
            }

            @Nested
            class OtherKeysTypes {

                Type value = Types.primitive(BINARY, OPTIONAL).as(stringType()).named(MAP_VALUE);

                @Test
                void integerKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Integer, String> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(INTEGER, STRING));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void shortKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Short, String> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(SHORT, STRING));

                    var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(mainRecord, groupType));

                    var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
                }

                @Test
                void byteKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Byte, String> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(BYTE, STRING));

                    var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(mainRecord, groupType));

                    var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
                }

                @Test
                void longKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT64, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Long, String> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(LONG, STRING));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void floatKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.FLOAT, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Float, String> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(FLOAT, STRING));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void floatFromDoubleKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Float, String> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(FLOAT, STRING));

                    var filter = new ReadRecordModelSchemaFilter(strictNumericConfig);
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(mainRecord, groupType));

                    var filterNonStrict = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filterNonStrict.project(mainRecord, groupType));
                }

                @Test
                void doubleKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Double, String> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(DOUBLE, STRING));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                enum Category {
                    one, two
                }

                @Test
                void enumKey() {
                    Type key = Types.primitive(BINARY, REQUIRED).as(enumType()).named(MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Category, String> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(ENUM.notNull().ofType(Category.class), STRING));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void enumToStringKey() {
                    Type key = Types.primitive(BINARY, REQUIRED).as(enumType()).named(MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<String, String> ids) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("ids", MAP.ofTypes(STRING, STRING));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void compositeKey() {
                    Type key = new GroupType(REQUIRED, MAP_KEY, fieldId, fieldAge);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("child");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record Child(String id, int age) {
                    }
                    record MapValueComposite(String name, Map<Child, String> child) {
                    }
                    var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("id", STRING)
                            .withField("age", INTEGER.notNull());
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("child", MAP.ofTypes(childRecord, STRING));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
                    assertEquals(groupType, filter.project(mainRecord, groupType));
                }

                @Test
                void compositeValueMatchFields() {
                    // Supported, but bad practice remove elements from Key map
                    Type key = new GroupType(REQUIRED, MAP_KEY, fieldId, fieldAge, fieldActive);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("child");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record Child(String id, int age) {
                    }
                    record MapValueComposite(String name, Map<Child, String> child) {
                    }
                    var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("id", STRING)
                            .withField("age", INTEGER.notNull());
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("child", MAP.ofTypes(childRecord, STRING));

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                    Type expectedKey = new GroupType(REQUIRED, MAP_KEY, fieldId, fieldAge);
                    Type expectedMapType = Types.map(OPTIONAL).key(expectedKey).value(value).named("child");
                    GroupType groupTypeExpected = new MessageType("foo", fieldName, expectedMapType);
                    assertEquals(groupTypeExpected, filter.project(mainRecord, groupType));
                }

                @Test
                void nestedMapsKeyAreNotSupported() {
                    Type nestedValueId = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
                    Type innerMapKeyType = Types.map(REQUIRED).key(nestedValueId).value(value).named(MAP_KEY);
                    Type count = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type firstMapType = Types.map(OPTIONAL).key(innerMapKeyType).value(count).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                    record NestedMaps(String name, Map<Map<String, Integer>, Integer> values) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("values", MAP.ofTypes(MAP.ofTypes(STRING, INTEGER), INTEGER));
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(mainRecord, groupType));
                }

                @Test
                void nestedCollectionsKeyAreNotSupported() {
                    Type nestedValueId = Types.primitive(BINARY, REQUIRED).as(stringType()).named(ELEMENT);
                    Type innerListKeyType = listOfElements(REQUIRED, MAP_KEY, nestedValueId);
                    Type count = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type firstMapType = Types.map(OPTIONAL).key(innerListKeyType).value(count).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);

                    var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);

                    record NestedMaps(String name, Map<List<String>, Integer> values) {
                    }
                    var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                            .withField("name", STRING)
                            .withField("values", MAP.ofTypes(LIST.ofType(STRING), INTEGER));

                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(mainRecord, groupType));
                }
            }
        }

    }

    @Nested
    class NullabilityOfCollectionsAndMaps {

        Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
        Type mapKey = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);

        private void assertFailsOnlyWhenEnabled(GroupType groupType, ReadRecordModelType<?> model, String expectedColumn) {
            var filterDefault = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(groupType, filterDefault.project(model, groupType));

            var filterFailOnNull = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNull.project(model, groupType));
            assertTrue(exception.getMessage().contains("\"" + expectedColumn + "\""), exception.getMessage());
        }

        private void assertNeverFails(GroupType groupType, ReadRecordModelType<?> model) {
            var filterFailOnNull = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);
            assertEquals(groupType, filterFailOnNull.project(model, groupType));
        }

        @Nested
        class ListColumn {

            @Test
            void optionalColumnDeclaredNotNull() {
                Type element = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType groupType = new MessageType("foo", fieldName, listOfElements(OPTIONAL, "ids", element));

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(INTEGER.notNull()).notNull());
                assertFailsOnlyWhenEnabled(groupType, model, "ids");
            }

            @Test
            void optionalColumnNotDeclaredNotNull() {
                Type element = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType groupType = new MessageType("foo", fieldName, listOfElements(OPTIONAL, "ids", element));

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(INTEGER.notNull()));
                assertNeverFails(groupType, model);
            }

            @Test
            void requiredColumnDeclaredNotNull() {
                Type element = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType groupType = new MessageType("foo", fieldName, listOfElements(REQUIRED, "ids", element));

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(INTEGER.notNull()).notNull());
                assertNeverFails(groupType, model);
            }

            @Test
            void optionalElementDeclaredNotNull() {
                Type element = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                GroupType groupType = new MessageType("foo", fieldName, listOfElements(OPTIONAL, "ids", element));

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(INTEGER.notNull()));
                assertFailsOnlyWhenEnabled(groupType, model, "ids.element");
            }

            @Test
            void optionalElementNotDeclaredNotNull() {
                Type element = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                GroupType groupType = new MessageType("foo", fieldName, listOfElements(OPTIONAL, "ids", element));

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(INTEGER));
                assertNeverFails(groupType, model);
            }

            @Test
            void requiredElementDeclaredNotNull() {
                Type element = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType groupType = new MessageType("foo", fieldName, listOfElements(OPTIONAL, "ids", element));

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(INTEGER.notNull()));
                assertNeverFails(groupType, model);
            }

            @Test
            void twoLevelElementCanNotBeNull() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType groupType = new MessageType("foo", fieldName, listType(OPTIONAL, "ids", repeated));

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(INTEGER.notNull()));
                assertNeverFails(groupType, model);
            }

            @Test
            void oneLevelElementCanNotBeNull() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, "ids");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(INTEGER.notNull()));
                assertNeverFails(groupType, model);
            }

            @Test
            void optionalRecordElementDeclaredNotNull() {
                Type id = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, "id");
                GroupType element = buildGroup(OPTIONAL).addField(id).named(ELEMENT);
                GroupType groupType = new MessageType("foo", fieldName, listOfElements(OPTIONAL, "children", element));

                var child = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", INTEGER);
                var notNullChild = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("id", INTEGER).notNull();

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("children", LIST.ofType(notNullChild));
                assertFailsOnlyWhenEnabled(groupType, model, "children.element");

                var nullableModel = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("children", LIST.ofType(child));
                assertNeverFails(groupType, nullableModel);
            }

            @Test
            void optionalNestedListElementDeclaredNotNull() {
                Type innerElement = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType innerList = listOfElements(OPTIONAL, ELEMENT, innerElement);
                GroupType groupType = new MessageType("foo", fieldName, listOfElements(OPTIONAL, "ids", innerList));

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", LIST.ofType(LIST.ofType(INTEGER.notNull()).notNull()));
                assertFailsOnlyWhenEnabled(groupType, model, "ids.element");
            }
        }

        @Nested
        class MapColumn {

            @Test
            void optionalColumnDeclaredNotNull() {
                Type value = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_VALUE);
                Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                GroupType groupType = new MessageType("foo", fieldName, mapType);

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", MAP.ofTypes(STRING, INTEGER.notNull()).notNull());
                assertFailsOnlyWhenEnabled(groupType, model, "ids");
            }

            @Test
            void requiredColumnDeclaredNotNull() {
                Type value = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_VALUE);
                Type mapType = Types.map(REQUIRED).key(mapKey).value(value).named("ids");
                GroupType groupType = new MessageType("foo", fieldName, mapType);

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", MAP.ofTypes(STRING, INTEGER.notNull()).notNull());
                assertNeverFails(groupType, model);
            }

            @Test
            void optionalValueDeclaredNotNull() {
                Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                GroupType groupType = new MessageType("foo", fieldName, mapType);

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", MAP.ofTypes(STRING, INTEGER.notNull()));
                assertFailsOnlyWhenEnabled(groupType, model, "ids.value");
            }

            @Test
            void optionalValueNotDeclaredNotNull() {
                Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                GroupType groupType = new MessageType("foo", fieldName, mapType);

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", MAP.ofTypes(STRING.notNull(), INTEGER));
                assertNeverFails(groupType, model);
            }

            @Test
            void optionalListValueDeclaredNotNull() {
                Type listElement = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType value = listOfElements(OPTIONAL, MAP_VALUE, listElement);
                Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                GroupType groupType = new MessageType("foo", fieldName, mapType);

                var model = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                        .withField("name", STRING)
                        .withField("ids", MAP.ofTypes(STRING, LIST.ofType(INTEGER.notNull()).notNull()));
                assertFailsOnlyWhenEnabled(groupType, model, "ids.value");
            }
        }
    }

    @Nested
    class MissingFields {

        @Test
        void parquetColumnsCanBeSkipped() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge);

            record Main(String id, String name) {
            }
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertEquals(new MessageType("foo", fieldName, fieldId), filter.project(mainRecord, groupType));
        }

        @Test
        void ifFieldIsMissingValidationFails() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge);

            record Main(String id, String name, int age, String missingField) {
            }
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING)
                    .withField("age", INTEGER.notNull())
                    .withField("missingField", STRING);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(CarpetMissingColumnException.class, () -> filter.project(mainRecord, groupType));
        }

        @Test
        void ifFieldIsMissingValidationDoesntFailIfIgnoreUnknown() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge);

            record Main(String id, String name, int age, String missingField) {
            }
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING)
                    .withField("age", INTEGER.notNull())
                    .withField("missingField", STRING);

            var filter = new ReadRecordModelSchemaFilter(dontFailOnMissingFields);
            assertEquals(groupType, filter.project(mainRecord, groupType));
        }

        @Test
        void ifFieldInCompositeIsMissingValidationFails() {
            Type fieldCode = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("code");
            Type fieldSize = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, "size");
            GroupType childGroupType = new GroupType(OPTIONAL, "child", fieldCode, fieldSize);

            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge, childGroupType);

            record Child(String code, double size, int missingField) {
            }
            record CompositeMain(String id, String name, int age, Child child) {
            }
            var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("code", STRING)
                    .withField("size", DOUBLE.notNull())
                    .withField("missingField", INTEGER.notNull());
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING)
                    .withField("age", INTEGER.notNull())
                    .withField("child", childRecord);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(CarpetMissingColumnException.class, () -> filter.project(mainRecord, groupType));
        }

        @Test
        void ifFieldInCompositeIsMissingValidationDoesntFailIfIgnoreUnknown() {
            Type fieldCode = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("code");
            Type fieldSize = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, "size");
            GroupType childGroupType = new GroupType(OPTIONAL, "child", fieldCode, fieldSize);

            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge, childGroupType);

            record Child(String code, double size, int missingField) {
            }
            record CompositeMain(String id, String name, int age, Child child) {
            }
            var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("code", STRING)
                    .withField("size", DOUBLE.notNull())
                    .withField("missingField", INTEGER.notNull());
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING)
                    .withField("age", INTEGER.notNull())
                    .withField("child", childRecord);

            var filter = new ReadRecordModelSchemaFilter(dontFailOnMissingFields);
            assertEquals(groupType, filter.project(mainRecord, groupType));
        }

        @Test
        void ifFieldInCompositeListIsMissingValidationFails() {
            Type fieldCode = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("code");
            Type fieldSize = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, "size");
            GroupType childGroupType = new GroupType(OPTIONAL, "element", fieldCode, fieldSize);

            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType listType = listOfElements(OPTIONAL, "children", childGroupType);
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge, listType);

            record Child(String code, double size, int missingField) {
            }

            record CompositeMain(String id, String name, int age, List<Child> children) {
            }
            var childRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("code", STRING)
                    .withField("size", DOUBLE.notNull())
                    .withField("missingField", INTEGER.notNull());
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING)
                    .withField("age", INTEGER.notNull())
                    .withField("child", LIST.ofType(childRecord));

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(CarpetMissingColumnException.class, () -> filter.project(mainRecord, groupType));
        }
    }

    @Nested
    class IncompatibleTypes {

        @Test
        void numericIsIncompatibleWithString() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge);

            record Main(String id, String name, String age) {
            }
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING)
                    .withField("age", STRING);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(mainRecord, groupType));
        }

        @Test
        void stringIsIncompatibleWithNumeric() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge);

            record Main(String id, int name, int age) {
            }
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", INTEGER.notNull())
                    .withField("age", INTEGER.notNull());

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(mainRecord, groupType));
        }

        @Test
        void primitiveIsIncompatibleWithList() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge);

            record Main(String id, String name, List<Integer> age) {
            }
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING)
                    .withField("age", LIST.ofType(INTEGER));

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(mainRecord, groupType));
        }

        @Test
        void oneLevelsListIsIncompatibleWithPrimitive() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, "ages");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge);

            record Main(String id, String name, Integer ages) {
            }
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING)
                    .withField("ages", INTEGER);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(mainRecord, groupType));
        }

        @Test
        void twoLevelsListIsIncompatibleWithPrimitive() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, "element");
            GroupType listType = ConversionPatterns.listType(OPTIONAL, "ages", fieldAge);
            GroupType groupType = new MessageType("foo", fieldName, fieldId, listType);

            record Main(String id, String name, Integer ages) {
            }
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING)
                    .withField("ages", INTEGER);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(mainRecord, groupType));
        }

        @Test
        void threeLevelsListIsIncompatibleWithPrimitive() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "element");
            GroupType listType = listOfElements(OPTIONAL, "ages", fieldAge);
            GroupType groupType = new MessageType("foo", fieldName, fieldId, listType);

            record Main(String id, String name, Integer ages) {
            }
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING)
                    .withField("ages", INTEGER);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(mainRecord, groupType));
        }

        @Test
        void primitiveIsIncompatibleWithMap() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldCode = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("code");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldCode);

            record Main(String id, String name, Map<Integer, String> code) {
            }
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING)
                    .withField("code", MAP.ofTypes(INTEGER, STRING));

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(mainRecord, groupType));
        }

        @Test
        void mapIsIncompatibleWithPrimitive() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type key = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
            Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
            Type fieldCode = Types.map(OPTIONAL).key(key).value(value).named("code");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldCode);

            record Main(String id, String name, Integer code) {
            }
            var mainRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("id", STRING)
                    .withField("name", STRING)
                    .withField("code", INTEGER);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(mainRecord, groupType));
        }

    }

    @Nested
    class GroupVariantConversion {

        @Test
        void fieldRequired() {
            Type field = buildGroup(REQUIRED)
                    .as(variantType((byte) 1))
                    .addField(Types.primitive(BINARY, REQUIRED).named("metadata"))
                    .addField(Types.primitive(BINARY, REQUIRED).named("value"))
                    .named("value");
            GroupType groupType = new MessageType("foo", field);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var readRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", VARIANT.notNull());
            assertEquals(groupType, filter.project(readRecord, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = buildGroup(OPTIONAL)
                    .as(variantType((byte) 1))
                    .addField(Types.primitive(BINARY, REQUIRED).named("metadata"))
                    .addField(Types.primitive(BINARY, REQUIRED).named("value"))
                    .named("value");
            GroupType groupType = new MessageType("foo", field);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var notNullRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", VARIANT.notNull());
            assertEquals(groupType, filter.project(notNullRecord, groupType));

            var filterFailOnNull = new ReadRecordModelSchemaFilter(failOnNullForPrimitives);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNull.project(notNullRecord, groupType));

            var nullableRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("value", VARIANT);
            assertEquals(groupType, filterFailOnNull.project(nullableRecord, groupType));
        }

        @Test
        void variantInCollectionAndMap() {
            Type element = buildGroup(REQUIRED)
                    .as(variantType((byte) 1))
                    .addField(Types.primitive(BINARY, REQUIRED).named("metadata"))
                    .addField(Types.primitive(BINARY, REQUIRED).named("value"))
                    .named(ELEMENT);
            Type list = listOfElements(REQUIRED, "values", element);
            Type mapValue = buildGroup(OPTIONAL)
                    .as(variantType((byte) 1))
                    .addField(Types.primitive(BINARY, REQUIRED).named("metadata"))
                    .addField(Types.primitive(BINARY, REQUIRED).named("value"))
                    .named(MAP_VALUE);
            Type map = Types.map(OPTIONAL)
                    .key(Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY))
                    .value(mapValue)
                    .named("mapValues");
            GroupType groupType = new MessageType("foo", list, map);

            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            var readRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("values", LIST.ofType(VARIANT))
                    .withField("mapValues", MAP.ofTypes(STRING, VARIANT));
            assertEquals(groupType, filter.project(readRecord, groupType));
        }

    }

    @Nested
    class ListOrMapDeclaredForOtherColumn {

        private final Type mapKey = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
        private final Type primitiveElement = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);

        private GroupType mapWithValue(Type value) {
            return new MessageType("foo", Types.map(OPTIONAL).key(mapKey).value(value).named("values"));
        }

        private String message(ReadRecordModelType<?> readRecord, GroupType schema) {
            var filter = new ReadRecordModelSchemaFilter(defaultReadConfig);
            return assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(readRecord, schema)).getMessage();
        }

        @Test
        void primitiveMapValueIsIncompatibleWithCollection() {
            GroupType schema = mapWithValue(new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE));
            var readRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("values", MAP.ofTypes(STRING, LIST.ofType(INTEGER)));

            assertEquals("Value of map field values of " + MockEntity.class.getName()
                    + " is declared as a collection, but column 'values' has a primitive value (INT32)",
                    message(readRecord, schema));
        }

        @Test
        void primitiveMapValueIsIncompatibleWithMap() {
            GroupType schema = mapWithValue(new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE));
            var readRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("values", MAP.ofTypes(STRING, MAP.ofTypes(STRING, INTEGER)));

            assertEquals("Value of map field values of " + MockEntity.class.getName()
                    + " is declared as a map, but column 'values' has a primitive value (INT32)",
                    message(readRecord, schema));
        }

        @Test
        void groupMapValueIsIncompatibleWithCollection() {
            Type value = buildGroup(OPTIONAL)
                    .addField(new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "id"))
                    .named(MAP_VALUE);
            GroupType schema = mapWithValue(value);
            var readRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("values", MAP.ofTypes(STRING, LIST.ofType(INTEGER)));

            assertEquals("Value of map field values of " + MockEntity.class.getName()
                    + " is declared as a collection, but column 'values' has a group value that is neither"
                    + " a list nor a map", message(readRecord, schema));
        }

        @Test
        void primitiveListElementIsIncompatibleWithCollection() {
            GroupType schema = new MessageType("foo", listOfElements(OPTIONAL, "ids", primitiveElement));
            var readRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("ids", LIST.ofType(LIST.ofType(INTEGER)));

            assertEquals("Element of list field ids of " + MockEntity.class.getName()
                    + " is declared as a collection, but column 'ids' has a primitive value (INT32)",
                    message(readRecord, schema));
        }

        @Test
        void primitiveListElementIsIncompatibleWithMap() {
            GroupType schema = new MessageType("foo", listOfElements(OPTIONAL, "ids", primitiveElement));
            var readRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("ids", LIST.ofType(MAP.ofTypes(STRING, INTEGER)));

            assertEquals("Element of list field ids of " + MockEntity.class.getName()
                    + " is declared as a map, but column 'ids' has a primitive value (INT32)",
                    message(readRecord, schema));
        }

        @Test
        void twoLevelPrimitiveListElementIsIncompatibleWithCollection() {
            Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
            GroupType schema = new MessageType("foo", listType(OPTIONAL, "ids", repeated));
            var readRecord = readRecordModel(MockEntity.class).valueObjectType(MockEntity::new)
                    .withField("ids", LIST.ofType(LIST.ofType(INTEGER)));

            assertEquals("Element of list field ids of " + MockEntity.class.getName()
                    + " is declared as a collection, but column 'ids' has a primitive value (INT32)",
                    message(readRecord, schema));
        }

    }

}
