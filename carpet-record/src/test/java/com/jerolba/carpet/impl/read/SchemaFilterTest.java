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

import static com.jerolba.carpet.FieldMatchingStrategy.BEST_EFFORT;
import static com.jerolba.carpet.FieldMatchingStrategy.FIELD_NAME;
import static com.jerolba.carpet.FieldMatchingStrategy.SNAKE_CASE;
import static org.apache.parquet.schema.ConversionPatterns.listOfElements;
import static org.apache.parquet.schema.ConversionPatterns.listType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.bsonType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.decimalType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.enumType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.intType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.jsonType;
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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.SortedSet;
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
import org.apache.parquet.variant.Variant;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import com.jerolba.carpet.CarpetMissingColumnException;
import com.jerolba.carpet.RecordTypeConversionException;
import com.jerolba.carpet.annotation.Alias;
import com.jerolba.carpet.annotation.NotNull;
import com.jerolba.carpet.impl.NullabilityAnnotations;

class SchemaFilterTest {

    private static final String ELEMENT = "element";
    private static final String MAP_VALUE = "value";
    private static final String MAP_KEY = "key";

    private final SchemaValidation defaultReadConfig = new SchemaValidation(true, false, false);
    private final SchemaValidation strictNumericConfig = new SchemaValidation(true, true, false);
    private final SchemaValidation dontFailOnMissingFields = new SchemaValidation(false, false, false);
    private final SchemaValidation failOnNullForPrimitives = new SchemaValidation(true, false, true);
    private final ColumnToFieldMapper defaultFieldMapper = new ColumnToFieldMapper(FIELD_NAME);

    @Nested
    class FieldInt32Conversion {

        @Test
        void fieldRequired() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record PrimitiveInteger(int value) {
            }
            assertEquals(groupType, filter.project(PrimitiveInteger.class, groupType));

            record ObjectInteger(Integer value) {
            }
            assertEquals(groupType, filter.project(ObjectInteger.class, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, "value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            SchemaFilter filterFailOnNotNullable = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);

            record PrimitiveInteger(int value) {
            }
            assertEquals(groupType, filterDefault.project(PrimitiveInteger.class, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(PrimitiveInteger.class, groupType));

            record ObjectInteger(Integer value) {
            }
            assertEquals(groupType, filterDefault.project(ObjectInteger.class, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(ObjectInteger.class, groupType));
        }

        @Test
        void castToLongIsSupported() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record PrimitiveLong(long value) {
            }
            assertEquals(groupType, filter.project(PrimitiveLong.class, groupType));

            record ObjectLong(Long value) {
            }
            assertEquals(groupType, filter.project(ObjectLong.class, groupType));
        }

        @Test
        void castToShortIsSupportedIfStrictNotActive() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveShort(short value) {
            }
            record ObjectShort(Short value) {
            }

            SchemaFilter filterStrict = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(PrimitiveShort.class, groupType));
            assertThrows(RecordTypeConversionException.class, () -> filterStrict.project(ObjectShort.class, groupType));

            SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filterNonStrict.project(PrimitiveShort.class, groupType));
            assertEquals(groupType, filterNonStrict.project(ObjectShort.class, groupType));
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

            SchemaFilter filterStrict = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
            assertEquals(groupType, filterStrict.project(PrimitiveShort.class, groupType));
            assertEquals(groupType, filterStrict.project(ObjectShort.class, groupType));

            SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filterNonStrict.project(PrimitiveShort.class, groupType));
            assertEquals(groupType, filterNonStrict.project(ObjectShort.class, groupType));
        }

        @Test
        void castToByteIsSupportedIfStrictNotActive() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveByte(byte value) {
            }
            record ObjectByte(Byte value) {
            }

            SchemaFilter filterStrict = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(PrimitiveByte.class, groupType));
            assertThrows(RecordTypeConversionException.class, () -> filterStrict.project(ObjectByte.class, groupType));

            SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filterNonStrict.project(PrimitiveByte.class, groupType));
            assertEquals(groupType, filterNonStrict.project(ObjectByte.class, groupType));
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

            SchemaFilter filterStrict = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
            assertEquals(groupType, filterStrict.project(PrimitiveByte.class, groupType));
            assertEquals(groupType, filterStrict.project(ObjectByte.class, groupType));

            SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filterNonStrict.project(PrimitiveByte.class, groupType));
            assertEquals(groupType, filterNonStrict.project(ObjectByte.class, groupType));
        }

    }

    @Nested
    class FieldInt64Conversion {

        @Test
        void fieldRequired() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT64, "value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record PrimitiveLong(long value) {
            }
            assertEquals(groupType, filter.project(PrimitiveLong.class, groupType));

            record ObjectLong(Long value) {
            }
            assertEquals(groupType, filter.project(ObjectLong.class, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT64, "value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            SchemaFilter filterFailOnNotNullable = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);

            record PrimitiveLong(long value) {
            }
            assertEquals(groupType, filterDefault.project(PrimitiveLong.class, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(PrimitiveLong.class, groupType));

            record ObjectLong(Long value) {
            }
            assertEquals(groupType, filterDefault.project(PrimitiveLong.class, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(ObjectLong.class, groupType));
        }

        @Test
        void castToIntIsSupportedIfStrictNotActive() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT64, "value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveInt(int value) {
            }
            record ObjectInteger(Integer value) {
            }

            SchemaFilter filterStrict = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(PrimitiveInt.class, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(ObjectInteger.class, groupType));

            SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filterNonStrict.project(PrimitiveInt.class, groupType));
            assertEquals(groupType, filterNonStrict.project(ObjectInteger.class, groupType));
        }

        @Test
        void castToShortIsSupportedIfStrictNotActive() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT64, "value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveShort(short value) {
            }
            record ObjectShort(Short value) {
            }

            SchemaFilter filterStrict = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(PrimitiveShort.class, groupType));
            assertThrows(RecordTypeConversionException.class, () -> filterStrict.project(ObjectShort.class, groupType));

            SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filterNonStrict.project(PrimitiveShort.class, groupType));
            assertEquals(groupType, filterNonStrict.project(ObjectShort.class, groupType));
        }

        @Test
        void castToByteIsSupportedIfStrictNotActive() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT64, "value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveByte(byte value) {
            }
            record ObjectByte(Byte value) {
            }

            SchemaFilter filterStrict = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(PrimitiveByte.class, groupType));
            assertThrows(RecordTypeConversionException.class, () -> filterStrict.project(ObjectByte.class, groupType));

            SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filterNonStrict.project(PrimitiveByte.class, groupType));
            assertEquals(groupType, filterNonStrict.project(ObjectByte.class, groupType));
        }

    }

    @Nested
    class FieldFloatConversion {

        @Test
        void fieldRequired() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.FLOAT, "value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record PrimitiveFloat(float value) {
            }
            assertEquals(groupType, filter.project(PrimitiveFloat.class, groupType));

            record ObjectFloat(Float value) {
            }
            assertEquals(groupType, filter.project(ObjectFloat.class, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = new PrimitiveType(OPTIONAL, PrimitiveTypeName.FLOAT, "value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            SchemaFilter filterFailOnNotNullable = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);

            record PrimitiveFloat(float value) {
            }
            assertEquals(groupType, filterDefault.project(PrimitiveFloat.class, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(PrimitiveFloat.class, groupType));

            record ObjectFloat(Float value) {
            }
            assertEquals(groupType, filterDefault.project(ObjectFloat.class, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(ObjectFloat.class, groupType));
        }

        @Test
        void castToDoubleIsSupported() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.FLOAT, "value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record PrimitiveDouble(double value) {
            }
            assertEquals(groupType, filter.project(PrimitiveDouble.class, groupType));

            record ObjectDouble(Double value) {
            }
            assertEquals(groupType, filter.project(ObjectDouble.class, groupType));
        }

    }

    @Nested
    class FieldDoubleConversion {

        @Test
        void fieldRequired() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, "value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record PrimitiveDouble(double value) {
            }
            assertEquals(groupType, filter.project(PrimitiveDouble.class, groupType));

            record ObjectDouble(Double value) {
            }
            assertEquals(groupType, filter.project(ObjectDouble.class, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = new PrimitiveType(OPTIONAL, PrimitiveTypeName.DOUBLE, "value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            SchemaFilter filterFailOnNotNullable = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);

            record PrimitiveDouble(double value) {
            }
            assertEquals(groupType, filterDefault.project(PrimitiveDouble.class, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(PrimitiveDouble.class, groupType));

            record ObjectDouble(Double value) {
            }
            assertEquals(groupType, filterDefault.project(ObjectDouble.class, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(ObjectDouble.class, groupType));
        }

        @Test
        void castToFloatIsSupportedIfStrictNotActive() {
            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, "value");
            GroupType groupType = new MessageType("foo", field);

            record PrimitiveFloat(float value) {
            }
            record ObjectFloat(Float value) {
            }

            SchemaFilter filterStrict = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class,
                    () -> filterStrict.project(PrimitiveFloat.class, groupType));
            assertThrows(RecordTypeConversionException.class, () -> filterStrict.project(ObjectFloat.class, groupType));

            SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filterNonStrict.project(PrimitiveFloat.class, groupType));
            assertEquals(groupType, filterNonStrict.project(ObjectFloat.class, groupType));
        }

    }

    @Nested
    class FieldStringConversion {

        @Test
        void fieldRequired() {
            Type field = Types.primitive(BINARY, REQUIRED).as(stringType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record NotNullString(@NotNull String value) {
            }
            assertEquals(groupType, filter.project(NotNullString.class, groupType));

            record NullableString(String value) {
            }
            assertEquals(groupType, filter.project(NullableString.class, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            SchemaFilter filterFailOnNotNullable = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);

            record NotNullString(@NotNull String value) {
            }
            assertEquals(groupType, filterDefault.project(NotNullString.class, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(NotNullString.class, groupType));

            record NullableString(String value) {
            }
            assertEquals(groupType, filterDefault.project(NullableString.class, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(NullableString.class, groupType));
        }

        @Test
        void stringFromEnum() {
            Type field = Types.primitive(BINARY, OPTIONAL).as(enumType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record StringObject(String value) {
            }
            assertEquals(groupType, filterDefault.project(StringObject.class, groupType));
        }

    }

    @Nested
    class FieldJsonConversion {

        @Test
        void fieldRequired() {
            Type field = Types.primitive(BINARY, REQUIRED).as(jsonType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record NotNullJson(@NotNull String value) {
            }
            assertEquals(groupType, filter.project(NotNullJson.class, groupType));

            record NullableJson(String value) {
            }
            assertEquals(groupType, filter.project(NullableJson.class, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = Types.primitive(BINARY, OPTIONAL).as(jsonType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            SchemaFilter filterFailOnNotNullable = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);

            record NotNullJson(@NotNull String value) {
            }
            assertEquals(groupType, filterDefault.project(NotNullJson.class, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(NotNullJson.class, groupType));

            record NullableJson(String value) {
            }
            assertEquals(groupType, filterDefault.project(NullableJson.class, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(NullableJson.class, groupType));
        }

    }

    @Nested
    class NotNullAnnotationPlacement {

        private final SchemaFilter failOnNull = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);
        private final SchemaFilter defaultFilter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

        @Test
        void annotationDeclaredOnlyOnTheTypeIsRecognized() {
            Type optional = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("email");
            GroupType groupType = new MessageType("foo", optional);

            record TypeUseOnly(@NullabilityAnnotations.NonNull String email) {
            }

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(TypeUseOnly.class, groupType));
            assertEquals("\"email\" (java.lang.String) on class \"" + TypeUseOnly.class.getName()
                    + "\" can not be null", exception.getMessage());
            assertEquals(groupType, defaultFilter.project(TypeUseOnly.class, groupType));
        }

        @Test
        void annotationDeclaredOnlyOnTheTypeIsValidWithRequiredColumn() {
            Type required = Types.primitive(BINARY, REQUIRED).as(stringType()).named("email");
            GroupType groupType = new MessageType("foo", required);

            record TypeUseOnly(@NullabilityAnnotations.NonNull String email) {
            }

            assertEquals(groupType, failOnNull.project(TypeUseOnly.class, groupType));
        }

        @Test
        void annotationDeclaredOnlyOnTheComponentIsRecognized() {
            Type optional = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("email");
            GroupType groupType = new MessageType("foo", optional);

            record ComponentOnly(@NullabilityAnnotations.NotNull String email) {
            }

            assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(ComponentOnly.class, groupType));
        }

        @Test
        void annotationThatTargetsComponentAndTypeIsRecognized() {
            Type optional = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("email");
            GroupType groupType = new MessageType("foo", optional);

            record BothTargets(@NotNull String email) {
            }

            assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(BothTargets.class, groupType));
        }

        @Test
        void notAnnotatedFieldAcceptsOptionalColumn() {
            Type optional = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("email");
            GroupType groupType = new MessageType("foo", optional);

            record NotAnnotated(String email) {
            }

            assertEquals(groupType, failOnNull.project(NotAnnotated.class, groupType));
        }

        @Test
        void typeUseAnnotationOfAListFieldIsRecognized() {
            Type element = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, ELEMENT);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "ids", element));

            record TypeUseList(@NullabilityAnnotations.NonNull List<Integer> ids) {
            }

            assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(TypeUseList.class, groupType));
        }

    }

    @Nested
    class FieldBsonConversion {

        @Test
        void fieldRequired() {
            Type field = Types.primitive(BINARY, REQUIRED).as(bsonType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record NotNullBson(@NotNull Binary value) {
            }
            assertEquals(groupType, filter.project(NotNullBson.class, groupType));

            record NullableBson(Binary value) {
            }
            assertEquals(groupType, filter.project(NullableBson.class, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = Types.primitive(BINARY, OPTIONAL).as(bsonType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            SchemaFilter filterFailOnNotNullable = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);

            record NotNullBson(@NotNull Binary value) {
            }
            assertEquals(groupType, filterDefault.project(NotNullBson.class, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(NotNullBson.class, groupType));

            record NullableBson(Binary value) {
            }
            assertEquals(groupType, filterDefault.project(NullableBson.class, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(NullableBson.class, groupType));
        }

    }

    @Nested
    class FieldBinaryConversion {

        @Test
        void fieldRequired() {
            Type field = Types.primitive(BINARY, REQUIRED).named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record NotNullBinary(@NotNull Binary value) {
            }
            assertEquals(groupType, filter.project(NotNullBinary.class, groupType));

            record NullableBinary(Binary value) {
            }
            assertEquals(groupType, filter.project(NullableBinary.class, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = Types.primitive(BINARY, OPTIONAL).named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            SchemaFilter filterFailOnNotNullable = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);

            record NotNullBinary(@NotNull Binary value) {
            }
            assertEquals(groupType, filterDefault.project(NotNullBinary.class, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(NotNullBinary.class, groupType));

            record NullableBinary(Binary value) {
            }
            assertEquals(groupType, filterDefault.project(NullableBinary.class, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(NullableBinary.class, groupType));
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
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record NotNullUuid(@NotNull UUID value) {
            }
            assertEquals(groupType, filter.project(NotNullUuid.class, groupType));

            record NullableUuid(UUID value) {
            }
            assertEquals(groupType, filter.project(NullableUuid.class, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = Types.primitive(FIXED_LEN_BYTE_ARRAY, OPTIONAL).as(uuidType())
                    .length(UUIDLogicalTypeAnnotation.BYTES)
                    .named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            SchemaFilter filterFailOnNotNullable = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);

            record NotNullUuid(@NotNull UUID value) {
            }
            assertEquals(groupType, filterDefault.project(NotNullUuid.class, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(NotNullUuid.class, groupType));

            record NullableUuid(UUID value) {
            }
            assertEquals(groupType, filterDefault.project(NullableUuid.class, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(NullableUuid.class, groupType));
        }

        @Test
        void castToStringIsSupported() {
            Type field = Types.primitive(FIXED_LEN_BYTE_ARRAY, OPTIONAL).as(uuidType())
                    .length(UUIDLogicalTypeAnnotation.BYTES)
                    .named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            SchemaFilter filterFailOnNotNullable = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);

            record NullableString(String value) {
            }
            assertEquals(groupType, filterDefault.project(NullableString.class, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(NullableString.class, groupType));
        }
    }

    @Nested
    class DecimalConversion {

        private final SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

        private GroupType decimalColumn(PrimitiveTypeName physical, int scale) {
            var builder = Types.primitive(physical, REQUIRED);
            if (physical == PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY) {
                builder = builder.length(8);
            }
            int precision = physical == PrimitiveTypeName.INT32 ? 9 : 15;
            return new MessageType("foo", builder.as(decimalType(scale, precision)).named("value"));
        }

        @Test
        void bigDecimalCanReadAnyPhysicalType() {
            record BigDecimalRecord(BigDecimal value) {
            }
            for (var physical : List.of(PrimitiveTypeName.INT32, PrimitiveTypeName.INT64, PrimitiveTypeName.BINARY,
                    PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)) {
                GroupType groupType = decimalColumn(physical, 2);
                assertEquals(groupType, filter.project(BigDecimalRecord.class, groupType));
            }
        }

        @Test
        void decimalWithScaleCanNotBeReadAsOtherNumbers() {
            record AsDouble(double value) {
            }
            record AsFloat(float value) {
            }
            record AsLong(long value) {
            }
            record AsInteger(Integer value) {
            }
            record AsShort(short value) {
            }
            for (var physical : List.of(PrimitiveTypeName.INT32, PrimitiveTypeName.INT64)) {
                GroupType groupType = decimalColumn(physical, 2);
                for (var recordClass : List.of(AsDouble.class, AsFloat.class, AsLong.class, AsInteger.class,
                        AsShort.class)) {
                    var exception = assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(recordClass, groupType), recordClass + " " + physical);
                    assertTrue(exception.getMessage().contains("can only be read as BigDecimal"),
                            exception.getMessage());
                }
            }
        }

        @Test
        void errorMessageNamesColumnAndType() {
            GroupType groupType = decimalColumn(PrimitiveTypeName.INT32, 2);

            record AsDouble(double value) {
            }
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(AsDouble.class, groupType));
            assertEquals("Parquet 'required int32 value (DECIMAL(9,2))' can not be converted to 'double': "
                    + "a DECIMAL column with scale or stored as binary can only be read as BigDecimal",
                    exception.getMessage());
        }

        @Test
        void binaryDecimalCanNotBeReadAsNumbers() {
            record AsDouble(double value) {
            }
            record AsLong(long value) {
            }
            for (var physical : List.of(PrimitiveTypeName.BINARY, PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)) {
                for (int scale : List.of(0, 2)) {
                    GroupType groupType = decimalColumn(physical, scale);
                    assertThrows(RecordTypeConversionException.class, () -> filter.project(AsDouble.class, groupType));
                    assertThrows(RecordTypeConversionException.class, () -> filter.project(AsLong.class, groupType));
                }
            }
        }

        @Test
        void decimalWithoutScaleStoredAsIntegerCanBeReadAsNumbers() {
            record AsLong(long value) {
            }
            record AsInteger(int value) {
            }
            record AsDouble(double value) {
            }
            for (var physical : List.of(PrimitiveTypeName.INT32, PrimitiveTypeName.INT64)) {
                GroupType groupType = decimalColumn(physical, 0);
                assertEquals(groupType, filter.project(AsLong.class, groupType));
                assertEquals(groupType, filter.project(AsDouble.class, groupType));
            }
            GroupType int32 = decimalColumn(PrimitiveTypeName.INT32, 0);
            assertEquals(int32, filter.project(AsInteger.class, int32));
        }

        @Test
        void decimalWithoutScaleHonorsStrictNumericConversion() {
            GroupType int64 = decimalColumn(PrimitiveTypeName.INT64, 0);
            SchemaFilter strictFilter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);

            record AsInteger(int value) {
            }
            assertEquals(int64, filter.project(AsInteger.class, int64));
            assertThrows(RecordTypeConversionException.class, () -> strictFilter.project(AsInteger.class, int64));
        }

        @Test
        void decimalListElementWithScaleCanNotBeReadAsDouble() {
            Type element = Types.primitive(PrimitiveTypeName.INT32, REQUIRED).as(decimalType(2, 9)).named(ELEMENT);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "values", element));

            record AsDoubles(List<Double> values) {
            }
            record AsBigDecimals(List<BigDecimal> values) {
            }
            assertThrows(RecordTypeConversionException.class, () -> filter.project(AsDoubles.class, groupType));
            assertEquals(groupType, filter.project(AsBigDecimals.class, groupType));
        }

        @Test
        void decimalMapValueWithScaleCanNotBeReadAsDouble() {
            Type key = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
            Type value = Types.primitive(PrimitiveTypeName.INT64, REQUIRED).as(decimalType(2, 15)).named(MAP_VALUE);
            GroupType groupType = new MessageType("foo", Types.map(OPTIONAL).key(key).value(value).named("values"));

            record AsDoubles(Map<String, Double> values) {
            }
            record AsBigDecimals(Map<String, BigDecimal> values) {
            }
            assertThrows(RecordTypeConversionException.class, () -> filter.project(AsDoubles.class, groupType));
            assertEquals(groupType, filter.project(AsBigDecimals.class, groupType));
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
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record NotNullEnum(@NotNull Category value) {
            }
            assertEquals(groupType, filter.project(NotNullEnum.class, groupType));

            record NullableEnum(Category value) {
            }
            assertEquals(groupType, filter.project(NullableEnum.class, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = Types.primitive(BINARY, OPTIONAL).as(enumType()).named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            SchemaFilter filterFailOnNotNullable = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);

            record NotNullEnum(@NotNull Category value) {
            }
            assertEquals(groupType, filterDefault.project(NotNullEnum.class, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(NotNullEnum.class, groupType));

            record NullableEnum(Category value) {
            }
            assertEquals(groupType, filterDefault.project(NullableEnum.class, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(NullableEnum.class, groupType));
        }

        @Test
        void castToStringIsSupported() {
            Type field = Types.primitive(BINARY, REQUIRED).as(enumType()).named("value");
            GroupType groupType = new MessageType("foo", field);

            record CastToString(String value) {
            }

            SchemaFilter filterStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filterStrict.project(CastToString.class, groupType));
        }

        @Test
        void stringCastToEnumIsSupported() {
            Type field = Types.primitive(BINARY, REQUIRED).as(stringType()).named("value");
            GroupType groupType = new MessageType("foo", field);

            record CastToEnum(Category value) {
            }

            SchemaFilter filterStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filterStrict.project(CastToEnum.class, groupType));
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
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record NotNullVariant(@NotNull Variant value) {
            }
            assertEquals(groupType, filter.project(NotNullVariant.class, groupType));

            record NullableVariant(Variant value) {
            }
            assertEquals(groupType, filter.project(NullableVariant.class, groupType));
        }

        @Test
        void fieldOptional() {
            Type field = buildGroup(OPTIONAL)
                    .as(variantType((byte) 1))
                    .addField(Types.primitive(BINARY, REQUIRED).named("metadata"))
                    .addField(Types.primitive(BINARY, REQUIRED).named("value"))
                    .named("value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filterDefault = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            SchemaFilter filterFailOnNotNullable = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);

            record NotNullVariant(@NotNull Variant value) {
            }
            assertEquals(groupType, filterDefault.project(NotNullVariant.class, groupType));
            assertThrows(RecordTypeConversionException.class,
                    () -> filterFailOnNotNullable.project(NotNullVariant.class, groupType));

            record NullableVariant(Variant value) {
            }
            assertEquals(groupType, filterDefault.project(NullableVariant.class, groupType));
            assertEquals(groupType, filterFailOnNotNullable.project(NullableVariant.class, groupType));
        }

    }

    @Nested
    class ParquetFieldsMatchingRecordFields {

        @Test
        void fieldsMatch() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type field2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", field1, field2);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record AllPresent(String name, int age) {
            }
            assertEquals(groupType, filter.project(AllPresent.class, groupType));
        }

        @Test
        void ifSchemaHasMoreFieldsThanNeededAreFilteredInProjection() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type field2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", field1, field2);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record OnlyName(String name) {
            }
            GroupType expectedName = new MessageType("foo", field1);
            assertEquals(expectedName, filter.project(OnlyName.class, groupType));

            record OnlyAge(int age) {
            }
            GroupType expectedAge = new MessageType("foo", field2);
            assertEquals(expectedAge, filter.project(OnlyAge.class, groupType));
        }

        @Test
        void ifSchemaHasLessFieldsThanNeededProjectionFails() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type field2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", field1, field2);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record MoreThanExisting(String name, int age, boolean active) {
            }

            assertThrows(CarpetMissingColumnException.class, () -> filter.project(MoreThanExisting.class, groupType));
        }

        @Test
        void ifSchemaHasLessFieldsThanNeededButSupportsItFieldsAreNulled() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type field2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", field1, field2);

            record MoreThanExisting(String name, int age, boolean active) {
            }

            SchemaFilter filter = new SchemaFilter(dontFailOnMissingFields, defaultFieldMapper);
            GroupType expectedAge = new MessageType("foo", field1, field2);
            assertEquals(expectedAge, filter.project(MoreThanExisting.class, groupType));
        }

    }

    @Nested
    class GroupColumnMappedToSimpleType {

        @Test
        void groupIsIncompatibleWithSimpleType() {
            Type id = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "id");
            Type value = buildGroup(OPTIONAL).addField(id).named("value");
            GroupType groupType = new MessageType("foo", value);

            record Main(String value) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, groupType));
            assertEquals("Column 'value' of '" + Main.class.getName() + "' is a group, but field 'value' is "
                    + "java.lang.String instead of a record, collection, map or Variant", exception.getMessage());
        }

        @Test
        void variantIsIncompatibleWithSimpleType() {
            Type value = buildGroup(OPTIONAL)
                    .as(variantType((byte) 1))
                    .addField(Types.primitive(BINARY, REQUIRED).named("metadata"))
                    .addField(Types.primitive(BINARY, REQUIRED).named("value"))
                    .named("value");
            GroupType groupType = new MessageType("foo", value);

            record Main(String value) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, groupType));
            assertEquals("Column 'value' of '" + Main.class.getName() + "' is a group, but field 'value' is "
                    + "java.lang.String instead of a record, collection, map or Variant", exception.getMessage());
        }

        @Test
        void nestedGroupErrorIncludesFullColumnPath() {
            Type id = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "id");
            Type detail = buildGroup(OPTIONAL).addField(id).named("detail");
            Type child = buildGroup(OPTIONAL).addField(detail).named("child");
            GroupType groupType = new MessageType("foo", child);

            record Child(String detail) {
            }
            record Main(Child child) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, groupType));
            assertEquals("Column 'child.detail' of '" + Child.class.getName() + "' is a group, but field "
                    + "'detail' is java.lang.String instead of a record, collection, map or Variant",
                    exception.getMessage());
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

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filter.project(CompositeMain.class, groupType));
        }

        @Test
        void ifSchemaHasMoreFieldsThanNeededAreFilteredInProjection() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type childField1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type childField2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            Type childField3 = new PrimitiveType(REQUIRED, PrimitiveTypeName.BOOLEAN, "active");
            GroupType childGroupType = new GroupType(OPTIONAL, "child", childField1, childField2,
                    childField3);
            GroupType groupType = new MessageType("foo", field1, childGroupType);

            record Child(String id, int age) {
            }
            record CompositeMain(String name, Child child) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            GroupType expectedChildGroupType = new GroupType(OPTIONAL, "child", childField1, childField2);
            GroupType expectedGroup = new MessageType("foo", field1, expectedChildGroupType);
            assertEquals(expectedGroup, filter.project(CompositeMain.class, groupType));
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

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(CarpetMissingColumnException.class, () -> filter.project(CompositeMain.class, groupType));
        }

        @Test
        void ifSchemaHasLessFieldsThanNeededButSupportsItFieldsAreNulled() {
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

            SchemaFilter filter = new SchemaFilter(dontFailOnMissingFields, defaultFieldMapper);

            assertEquals(groupType, filter.project(CompositeMain.class, groupType));
        }
    }

    @Nested
    class UnusableCollectionTypes {

        @Test
        void listImplementationWithoutEmptyConstructorFailsInSchemaValidation() {
            Type element = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "ids", element));

            record Main(SortedSet<Integer> ids) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(IllegalArgumentException.class,
                    () -> filter.project(Main.class, groupType));
            assertTrue(exception.getMessage().startsWith("Field ids of " + Main.class.getName() + ": "
                    + SortedSet.class.getName() + " can not be instantiated"), exception.getMessage());
        }

        @Test
        void oneLevelListImplementationWithoutEmptyConstructorFailsInSchemaValidation() {
            Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, "ids");
            GroupType groupType = new MessageType("foo", repeated);

            record Main(SortedSet<Integer> ids) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(IllegalArgumentException.class,
                    () -> filter.project(Main.class, groupType));
            assertTrue(exception.getMessage().startsWith("Field ids of " + Main.class.getName() + ": "
                    + SortedSet.class.getName() + " can not be instantiated"), exception.getMessage());
        }

        @Test
        void mapImplementationWithoutEmptyConstructorFailsInSchemaValidation() {
            Type key = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
            Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
            Type values = Types.map(OPTIONAL).key(key).value(value).named("values");
            GroupType groupType = new MessageType("foo", values);

            record Main(NavigableMap<String, Integer> values) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(IllegalArgumentException.class,
                    () -> filter.project(Main.class, groupType));
            assertTrue(exception.getMessage().startsWith("Field values of " + Main.class.getName() + ": "
                    + NavigableMap.class.getName() + " can not be instantiated"), exception.getMessage());
        }

        @Test
        void nestedCollectionImplementationWithoutEmptyConstructorFailsInSchemaValidation() {
            Type element = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
            GroupType inner = listOfElements(OPTIONAL, ELEMENT, element);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "ids", inner));

            record Main(List<SortedSet<Integer>> ids) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(IllegalArgumentException.class, () -> filter.project(Main.class, groupType));
        }

    }

    @Nested
    class SimpleClassesAreNotSupported {

        private static class NormalClass {
            private final String id;

            public NormalClass(String id) {
                this.id = id;
            }

            public String getId() {
                return id;
            }

        }

        @Test
        void javaBeanCanNotBeDeserialized() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            GroupType groupType = new MessageType("foo", field1);

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(NormalClass.class, groupType));
        }

        @Test
        void javaBeanCanNotBePartOfRecord() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type childField1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            GroupType childGroupType = new GroupType(OPTIONAL, "child", childField1);
            GroupType groupType = new MessageType("foo", field1, childGroupType);

            record ParentClass(String id, NormalClass child) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(ParentClass.class, groupType));

            record ChildRecord(String id) {
            }
            record ParentRecord(String id, ChildRecord child) {
            }
            assertEquals(groupType, filter.project(ParentRecord.class, groupType));
        }

        @Test
        void bigIntegerIsNotSupported() {
            Type field1 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT64, "id");
            GroupType groupType = new MessageType("foo", field1);

            record BigIntegerRecord(BigInteger id) {
            }
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(BigIntegerRecord.class, groupType));
        }

        @Test
        void bigDecimalIsNotSupported() {
            Type field1 = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, "value");
            GroupType groupType = new MessageType("foo", field1);

            record BigDecimalRecord(BigDecimal value) {
            }
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(BigDecimalRecord.class, groupType));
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

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelOnePrimitive.class, groupType));
            }

            @Test
            void shortCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, "ids");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Short> ids) {
                }

                SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(LevelOnePrimitive.class, groupType));

                SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filterNonStrict.project(LevelOnePrimitive.class, groupType));
            }

            @Test
            void byteCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, "ids");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Byte> ids) {
                }

                SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(LevelOnePrimitive.class, groupType));

                SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filterNonStrict.project(LevelOnePrimitive.class, groupType));
            }

            @Test
            void longCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT64, "ids");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Long> ids) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelOnePrimitive.class, groupType));
            }

            @Test
            void floatCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.FLOAT, "values");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Float> values) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelOnePrimitive.class, groupType));
            }

            @Test
            void floatFromDoubleCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.DOUBLE, "values");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Float> values) {
                }

                SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(LevelOnePrimitive.class, groupType));

                SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filterNonStrict.project(LevelOnePrimitive.class, groupType));
            }

            @Test
            void doubleCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.DOUBLE, "values");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<Double> values) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelOnePrimitive.class, groupType));
            }

            @Test
            void stringCollection() {
                Type repeated = Types.primitive(BINARY, REPEATED).as(stringType()).named("ids");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<String> ids) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelOnePrimitive.class, groupType));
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

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelOnePrimitive.class, groupType));
            }

            @Test
            void enumToStringCollection() {
                Type repeated = Types.primitive(BINARY, REPEATED).as(enumType()).named("categories");
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record LevelOnePrimitive(String name, List<String> categories) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelOnePrimitive.class, groupType));
            }

            @Test
            void compositeCollection() {
                GroupType repeated = new GroupType(REPEATED, "child", fieldId, fieldAge);
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record Child(String id, int age) {
                }
                record LevelOneComposite(String name, List<Child> child) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelOneComposite.class, groupType));
            }

            @Test
            void compositeCollectionMatchFields() {
                GroupType repeated = new GroupType(REPEATED, "child", fieldId, fieldAge, fieldActive);
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                record Child(String id, int age) {
                }
                record LevelOneComposite(String name, List<Child> child) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                GroupType repeatedExoected = new GroupType(REPEATED, "child", fieldId, fieldAge);
                GroupType groupTypeExpected = new MessageType("foo", fieldName, repeatedExoected);
                assertEquals(groupTypeExpected, filter.project(LevelOneComposite.class, groupType));
            }

            @Test
            void nestedCollectionsAreNotSupported() {
                GroupType repeatedChild = new GroupType(REPEATED, "nested", fieldId, fieldAge);
                GroupType repeated = new GroupType(REPEATED, "list", repeatedChild);
                GroupType groupType = new MessageType("foo", fieldName, repeated);
                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                record Child(String id, int age) {
                }
                record NestedCollections(String name, List<List<Child>> list) {
                }

                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(NestedCollections.class, groupType));

                record Nested(List<Child> nested) {
                }
                record ValidLevelOneComposite(String name, List<Nested> list) {
                }
                assertEquals(groupType, filter.project(ValidLevelOneComposite.class, groupType));
            }

            @Test
            void collectionCanBeFiltered() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, "ids");
                GroupType groupType = new MessageType("foo", fieldName, fieldActive, fieldId, repeated);

                record LevelOnePrimitive(String id, String name, boolean active) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                GroupType expected = new MessageType("foo", fieldName, fieldActive, fieldId);
                assertEquals(expected, filter.project(LevelOnePrimitive.class, groupType));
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

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelTwoPrimitive.class, groupType));
            }

            @Test
            void shortCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listType(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Short> ids) {
                }

                SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(LevelTwoPrimitive.class, groupType));

                SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filterNonStrict.project(LevelTwoPrimitive.class, groupType));
            }

            @Test
            void byteCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listType(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Byte> ids) {
                }

                SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(LevelTwoPrimitive.class, groupType));

                SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filterNonStrict.project(LevelTwoPrimitive.class, groupType));
            }

            @Test
            void longCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT64, ELEMENT);
                GroupType listType = listType(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Long> ids) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelTwoPrimitive.class, groupType));
            }

            @Test
            void floatCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.FLOAT, ELEMENT);
                GroupType listType = listType(OPTIONAL, "values", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Float> values) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelTwoPrimitive.class, groupType));
            }

            @Test
            void floatFromDoubleCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.DOUBLE, ELEMENT);
                GroupType listType = listType(OPTIONAL, "values", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Float> values) {
                }

                SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(LevelTwoPrimitive.class, groupType));

                SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filterNonStrict.project(LevelTwoPrimitive.class, groupType));
            }

            @Test
            void doubleCollection() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.DOUBLE, ELEMENT);
                GroupType listType = listType(OPTIONAL, "values", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<Double> values) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelTwoPrimitive.class, groupType));
            }

            @Test
            void stringCollection() {
                Type repeated = Types.primitive(BINARY, REPEATED).as(stringType()).named(ELEMENT);
                GroupType listType = listType(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelOnePrimitive(String name, List<String> ids) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelOnePrimitive.class, groupType));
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

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelOnePrimitive.class, groupType));
            }

            @Test
            void enumToStringCollection() {
                Type repeated = Types.primitive(BINARY, REPEATED).as(enumType()).named(ELEMENT);
                GroupType listType = listType(OPTIONAL, "categories", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelTwoPrimitive(String name, List<String> categories) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelTwoPrimitive.class, groupType));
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

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelTwoComposite.class, groupType));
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

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                GroupType repeatedExpected = new GroupType(REPEATED, "child", fieldId, fieldAge);
                GroupType listTypeExpected = listType(OPTIONAL, "child", repeatedExpected);
                GroupType groupTypeExpected = new MessageType("foo", fieldName, listTypeExpected);
                assertEquals(groupTypeExpected, filter.project(LevelTwoComposite.class, groupType));
            }

            @Test
            void nestedCollectionsWithPrimitivesAreSupported() {
                Type repeatedChild = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listType(REPEATED, ELEMENT, repeatedChild);
                GroupType repeated = listType(OPTIONAL, "values", listType);
                GroupType groupType = new MessageType("foo", fieldName, repeated);
                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                record NestedCollections(String name, List<List<Integer>> values) {
                }
                assertEquals(groupType, filter.project(NestedCollections.class, groupType));

                record Nested(List<Integer> nested) {
                }
                record ValidLevelTwoComposite(String name, List<Nested> list) {
                }
                assertThrows(CarpetMissingColumnException.class,
                        () -> filter.project(ValidLevelTwoComposite.class, groupType));
            }

            @Test
            void nestedCollectionsWithGroupAreSupported() {
                GroupType repeatedChild = new GroupType(REPEATED, ELEMENT, fieldId, fieldAge);
                GroupType listType = listType(REPEATED, ELEMENT, repeatedChild);
                GroupType repeated = listType(OPTIONAL, "values", listType);
                GroupType groupType = new MessageType("foo", fieldName, repeated);
                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                record Child(String id, int age) {
                }
                record NestedCollections(String name, List<List<Child>> values) {
                }
                assertEquals(groupType, filter.project(NestedCollections.class, groupType));

                record Nested(List<Child> nested) {
                }
                record ValidLevelTwoComposite(String name, List<Nested> list) {
                }
                assertThrows(CarpetMissingColumnException.class,
                        () -> filter.project(ValidLevelTwoComposite.class, groupType));
            }

            @Test
            void collectionCanBeFiltered() {
                Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listType(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, fieldActive, fieldId, listType);

                record LevelTwoPrimitive(String id, String name, boolean active) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                GroupType expected = new MessageType("foo", fieldName, fieldActive, fieldId);
                assertEquals(expected, filter.project(LevelTwoPrimitive.class, groupType));
            }

            @Test
            void nestedMapsAreSupported() {
                Type key = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
                Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                Type mapType = Types.map(REPEATED).key(key).value(value).named(ELEMENT);
                GroupType repeated = listType(OPTIONAL, "values", mapType);
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                record NestedMap(String name, List<Map<String, Integer>> values) {
                }
                assertEquals(groupType, filter.project(NestedMap.class, groupType));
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
                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelThreePrimitive.class, groupType));
            }

            @Test
            void shortCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Short> ids) {
                }
                SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(LevelThreePrimitive.class, groupType));

                SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filterNonStrict.project(LevelThreePrimitive.class, groupType));
            }

            @Test
            void byteCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Byte> ids) {
                }
                SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(LevelThreePrimitive.class, groupType));

                SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filterNonStrict.project(LevelThreePrimitive.class, groupType));
            }

            @Test
            void longCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT64, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Long> ids) {
                }
                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelThreePrimitive.class, groupType));
            }

            @Test
            void floatCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.FLOAT, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "values", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Float> values) {
                }
                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelThreePrimitive.class, groupType));
            }

            @Test
            void floatFromDoubleCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.DOUBLE, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "values", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Float> values) {
                }
                SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                assertThrows(RecordTypeConversionException.class,
                        () -> filter.project(LevelThreePrimitive.class, groupType));

                SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filterNonStrict.project(LevelThreePrimitive.class, groupType));
            }

            @Test
            void doubleCollection() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.DOUBLE, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "values", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<Double> values) {
                }
                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelThreePrimitive.class, groupType));
            }

            @Test
            void stringCollection() {
                Type repeated = Types.primitive(BINARY, OPTIONAL).as(stringType()).named(ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<String> ids) {
                }
                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelThreePrimitive.class, groupType));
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
                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelThreePrimitive.class, groupType));
            }

            @Test
            void enumToStringCollection() {
                Type repeated = Types.primitive(BINARY, OPTIONAL).as(enumType()).named(ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "categories", repeated);
                GroupType groupType = new MessageType("foo", fieldName, listType);

                record LevelThreePrimitive(String name, List<String> categories) {

                }
                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelThreePrimitive.class, groupType));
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

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                assertEquals(groupType, filter.project(LevelThreeComposite.class, groupType));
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

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                GroupType repeatedExpected = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                GroupType listTypeExpected = listOfElements(OPTIONAL, "child", repeatedExpected);
                GroupType groupTypeExpected = new MessageType("foo", fieldName, listTypeExpected);
                assertEquals(groupTypeExpected, filter.project(LevelThreeComposite.class, groupType));
            }

            @Test
            void nestedCollectionsWithPrimitivesAreSupported() {
                Type repeatedChild = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listOfElements(REPEATED, ELEMENT, repeatedChild);
                GroupType repeated = listOfElements(OPTIONAL, "values", listType);
                GroupType groupType = new MessageType("foo", fieldName, repeated);
                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                record NestedCollections(String name, List<List<Integer>> values) {
                }
                assertEquals(groupType, filter.project(NestedCollections.class, groupType));

                record Nested(List<Integer> nested) {
                }
                record ValidLevelThreeComposite(String name, List<Nested> list) {
                }
                assertThrows(CarpetMissingColumnException.class,
                        () -> filter.project(ValidLevelThreeComposite.class, groupType));
            }

            @Test
            void nestedCollectionsWithGroupAreSupported() {
                GroupType repeatedChild = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                GroupType listType = listOfElements(REPEATED, ELEMENT, repeatedChild);
                GroupType repeated = listOfElements(OPTIONAL, "values", listType);
                GroupType groupType = new MessageType("foo", fieldName, repeated);
                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                record Child(String id, int age) {
                }
                record NestedCollections(String name, List<List<Child>> values) {
                }
                assertEquals(groupType, filter.project(NestedCollections.class, groupType));

                record Nested(List<Child> nested) {
                }
                record ValidLevelThreeComposite(String name, List<Nested> values) {
                }
                assertThrows(CarpetMissingColumnException.class,
                        () -> filter.project(ValidLevelThreeComposite.class, groupType));
            }

            @Test
            void collectionCanBeFiltered() {
                Type repeated = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                GroupType listType = listOfElements(OPTIONAL, "ids", repeated);
                GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldActive, listType);

                record LevelThreePrimitive(String id, String name, boolean active) {
                }

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                GroupType expected = new MessageType("foo", fieldName, fieldId, fieldActive);
                assertEquals(expected, filter.project(LevelThreePrimitive.class, groupType));
            }

            @Test
            void nestedMapsAreSupported() {
                Type key = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
                Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                Type mapType = Types.map(REPEATED).key(key).value(value).named(ELEMENT);
                GroupType repeated = listOfElements(OPTIONAL, "values", mapType);
                GroupType groupType = new MessageType("foo", fieldName, repeated);

                SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                record NestedMap(String name, List<Map<String, Integer>> values) {
                }
                assertEquals(groupType, filter.project(NestedMap.class, groupType));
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

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapValuePrimitive.class, groupType));
                }

                @Test
                void shortValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Short> ids) {
                    }

                    SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(MapValuePrimitive.class, groupType));

                    SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filterNonStrict.project(MapValuePrimitive.class, groupType));
                }

                @Test
                void byteValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Byte> ids) {
                    }

                    SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(MapValuePrimitive.class, groupType));

                    SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filterNonStrict.project(MapValuePrimitive.class, groupType));
                }

                @Test
                void longValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT64, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Long> ids) {
                    }

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapValuePrimitive.class, groupType));
                }

                @Test
                void floatValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.FLOAT, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Float> values) {
                    }

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapValuePrimitive.class, groupType));
                }

                @Test
                void floatFromDoubleValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.DOUBLE, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Float> values) {
                    }

                    SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(MapValuePrimitive.class, groupType));

                    SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filterNonStrict.project(MapValuePrimitive.class, groupType));
                }

                @Test
                void doubleValue() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.DOUBLE, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, Double> values) {
                    }

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapValuePrimitive.class, groupType));
                }

                @Test
                void stringValue() {
                    Type value = Types.primitive(BINARY, OPTIONAL).as(stringType()).named(MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, String> ids) {
                    }

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapValuePrimitive.class, groupType));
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

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapValuePrimitive.class, groupType));
                }

                @Test
                void enumToStringValue() {
                    Type value = Types.primitive(BINARY, OPTIONAL).as(enumType()).named(MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("categories");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapValuePrimitive(String name, Map<String, String> categories) {
                    }

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapValuePrimitive.class, groupType));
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

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapValueComposite.class, groupType));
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

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                    Type valueExpected = new GroupType(OPTIONAL, MAP_VALUE, fieldId, fieldAge);
                    Type mapTypeExpected = Types.map(OPTIONAL).key(mapKey).value(valueExpected)
                            .named("child");
                    GroupType groupTypeExpected = new MessageType("foo", fieldName, mapTypeExpected);
                    assertEquals(groupTypeExpected, filter.project(MapValueComposite.class, groupType));
                }

                @Test
                void nestedMapValueWithPrimitivesAreSupported() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type innerMapType = Types.map(OPTIONAL).key(mapKey).value(value).named(MAP_VALUE);
                    Type firstMapType = Types.map(OPTIONAL).key(mapKey).value(innerMapType).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                    record NestedMaps(String name, Map<String, Map<String, Integer>> values) {
                    }
                    assertEquals(groupType, filter.project(NestedMaps.class, groupType));

                    record Nested(Map<String, Integer> nested) {
                    }
                    record InvalidNestedComposite(String name, Map<String, Nested> list) {
                    }
                    assertThrows(CarpetMissingColumnException.class,
                            () -> filter.project(InvalidNestedComposite.class, groupType));
                }

                @Test
                void nestedMapValueWithGroupAreSupported() {
                    GroupType groupChild = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                    GroupType innerMapType = Types.map(OPTIONAL).key(mapKey).value(groupChild).named(MAP_VALUE);
                    GroupType firstMapType = Types.map(OPTIONAL).key(mapKey).value(innerMapType).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);
                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                    record Child(String id, int age) {
                    }
                    record NestedMaps(String name, Map<String, Map<String, Child>> values) {
                    }
                    assertEquals(groupType, filter.project(NestedMaps.class, groupType));

                    record Nested(Map<String, Child> nested) {
                    }
                    record InvalidNestedComposite(String name, Map<String, Nested> list) {
                    }
                    assertThrows(CarpetMissingColumnException.class,
                            () -> filter.project(InvalidNestedComposite.class, groupType));
                }

                @Test
                void nestedMapValueWithGroupMatching() {
                    GroupType groupChild = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge, fieldActive);
                    GroupType innerMapType = Types.map(OPTIONAL).key(mapKey).value(groupChild).named(MAP_VALUE);
                    GroupType firstMapType = Types.map(OPTIONAL).key(mapKey).value(innerMapType).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);
                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                    record Child(String id, int age) {
                    }
                    record NestedMaps(String name, Map<String, Map<String, Child>> values) {
                    }

                    GroupType expectedGroupChild = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                    GroupType expectedInnerMapType = Types.map(OPTIONAL).key(mapKey).value(expectedGroupChild)
                            .named(MAP_VALUE);
                    GroupType expectedFirstMapType = Types.map(OPTIONAL).key(mapKey).value(expectedInnerMapType)
                            .named("values");
                    GroupType expectedGroupType = new MessageType("foo", fieldName, expectedFirstMapType);
                    assertEquals(expectedGroupType, filter.project(NestedMaps.class, groupType));
                }

                @Test
                void nestedCollectionValueWithPrimitivesAreSupported() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
                    GroupType innerListType = listOfElements(REPEATED, MAP_VALUE, value);
                    Type firstMapType = Types.map(OPTIONAL).key(mapKey).value(innerListType).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                    record NestedList(String name, Map<String, List<Integer>> values) {
                    }
                    assertEquals(groupType, filter.project(NestedList.class, groupType));

                    record Nested(List<Integer> nested) {
                    }
                    record InvalidNestedComposite(String name, Map<String, Nested> list) {
                    }
                    assertThrows(CarpetMissingColumnException.class,
                            () -> filter.project(InvalidNestedComposite.class, groupType));
                }

                @Test
                void nestedCollectionValueWithGroupAreSupported() {
                    GroupType value = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                    GroupType innerListType = listOfElements(REPEATED, MAP_VALUE, value);
                    Type firstMapType = Types.map(OPTIONAL).key(mapKey).value(innerListType).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                    record Child(String id, int age) {
                    }
                    record NestedList(String name, Map<String, List<Child>> values) {
                    }
                    assertEquals(groupType, filter.project(NestedList.class, groupType));

                    record Nested(Map<String, List<Child>> nested) {
                    }
                    record InvalidNestedComposite(String name, Map<String, Nested> list) {
                    }
                    assertThrows(CarpetMissingColumnException.class,
                            () -> filter.project(InvalidNestedComposite.class, groupType));
                }

                @Test
                void nestedCollectionValueWithGroupMatching() {
                    GroupType value = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge, fieldActive);
                    GroupType innerListType = listOfElements(REPEATED, MAP_VALUE, value);
                    Type firstMapType = Types.map(OPTIONAL).key(mapKey).value(innerListType).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                    record Child(String id, int age) {
                    }
                    record NestedList(String name, Map<String, List<Child>> values) {
                    }

                    GroupType expectedValue = new GroupType(OPTIONAL, ELEMENT, fieldId, fieldAge);
                    GroupType expectedInnerListType = listOfElements(REPEATED, MAP_VALUE, expectedValue);
                    Type expectedFirstMapType = Types.map(OPTIONAL).key(mapKey).value(expectedInnerListType)
                            .named("values");
                    GroupType expectedGroupType = new MessageType("foo", fieldName, expectedFirstMapType);
                    assertEquals(expectedGroupType, filter.project(NestedList.class, groupType));
                }

                @Test
                void mapCanBeFiltered() {
                    Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type mapType = Types.map(OPTIONAL).key(mapKey).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, fieldActive, mapType);

                    record MapFiltered(String name, boolean active) {
                    }

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                    GroupType expected = new MessageType("foo", fieldName, fieldActive);
                    assertEquals(expected, filter.project(MapFiltered.class, groupType));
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

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapKeyPrimitive.class, groupType));
                }

                @Test
                void shortKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Short, String> ids) {
                    }

                    SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(MapKeyPrimitive.class, groupType));

                    SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filterNonStrict.project(MapKeyPrimitive.class, groupType));
                }

                @Test
                void byteKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Byte, String> ids) {
                    }

                    SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(MapKeyPrimitive.class, groupType));

                    SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filterNonStrict.project(MapKeyPrimitive.class, groupType));
                }

                @Test
                void longKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT64, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Long, String> ids) {
                    }

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapKeyPrimitive.class, groupType));
                }

                @Test
                void floatKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.FLOAT, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Float, String> ids) {
                    }

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapKeyPrimitive.class, groupType));
                }

                @Test
                void floatFromDoubleKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Float, String> ids) {
                    }

                    SchemaFilter filter = new SchemaFilter(strictNumericConfig, defaultFieldMapper);
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(MapKeyPrimitive.class, groupType));

                    SchemaFilter filterNonStrict = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filterNonStrict.project(MapKeyPrimitive.class, groupType));
                }

                @Test
                void doubleKey() {
                    Type key = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<Double, String> ids) {
                    }

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapKeyPrimitive.class, groupType));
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

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapKeyPrimitive.class, groupType));
                }

                @Test
                void enumToStringKey() {
                    Type key = Types.primitive(BINARY, REQUIRED).as(enumType()).named(MAP_KEY);
                    Type mapType = Types.map(OPTIONAL).key(key).value(value).named("ids");
                    GroupType groupType = new MessageType("foo", fieldName, mapType);

                    record MapKeyPrimitive(String name, Map<String, String> ids) {
                    }

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapKeyPrimitive.class, groupType));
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

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
                    assertEquals(groupType, filter.project(MapValueComposite.class, groupType));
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

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                    Type expectedKey = new GroupType(REQUIRED, MAP_KEY, fieldId, fieldAge);
                    Type expectedMapType = Types.map(OPTIONAL).key(expectedKey).value(value).named("child");
                    GroupType groupTypeExpected = new MessageType("foo", fieldName, expectedMapType);
                    assertEquals(groupTypeExpected, filter.project(MapValueComposite.class, groupType));
                }

                @Test
                void nestedMapsKeyAreNotSupported() {
                    Type nestedValueId = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
                    Type innerMapKeyType = Types.map(REQUIRED).key(nestedValueId).value(value).named(MAP_KEY);
                    Type count = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type firstMapType = Types.map(OPTIONAL).key(innerMapKeyType).value(count).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                    record NestedMaps(String name, Map<Map<String, Integer>, Integer> values) {
                    }
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(NestedMaps.class, groupType));
                }

                @Test
                void nestedCollectionsKeyAreNotSupported() {
                    Type nestedValueId = Types.primitive(BINARY, REQUIRED).as(stringType()).named(ELEMENT);
                    Type innerListKeyType = listOfElements(REQUIRED, MAP_KEY, nestedValueId);
                    Type count = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_VALUE);
                    Type firstMapType = Types.map(OPTIONAL).key(innerListKeyType).value(count).named("values");
                    GroupType groupType = new MessageType("foo", fieldName, firstMapType);

                    SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

                    record NestedMaps(String name, Map<List<String>, Integer> values) {
                    }
                    assertThrows(RecordTypeConversionException.class,
                            () -> filter.project(NestedMaps.class, groupType));
                }
            }
        }

    }

    @Nested
    class NullabilityOfCollectionsAndMaps {

        private final SchemaFilter failOnNull = new SchemaFilter(failOnNullForPrimitives, defaultFieldMapper);
        private final SchemaFilter defaultFilter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

        private final Type mapKey = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);

        @Test
        void notNullListFieldFailsWithOptionalColumn() {
            Type element = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, ELEMENT);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "ids", element));

            record NotNullList(@NotNull List<Integer> ids) {
            }
            record NullableList(List<Integer> ids) {
            }

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(NotNullList.class, groupType));
            assertEquals("\"ids\" (java.util.List) on class \"" + NotNullList.class.getName()
                    + "\" can not be null", exception.getMessage());
            assertEquals(groupType, failOnNull.project(NullableList.class, groupType));
            assertEquals(groupType, defaultFilter.project(NotNullList.class, groupType));
        }

        @Test
        void notNullListFieldIsValidWithRequiredColumn() {
            Type element = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, ELEMENT);
            GroupType groupType = new MessageType("foo", listOfElements(REQUIRED, "ids", element));

            record NotNullList(@NotNull List<Integer> ids) {
            }
            assertEquals(groupType, failOnNull.project(NotNullList.class, groupType));
        }

        @Test
        void notNullMapFieldFailsWithOptionalColumn() {
            Type value = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_VALUE);
            GroupType groupType = new MessageType("foo",
                    Types.map(OPTIONAL).key(mapKey).value(value).named("values"));

            record NotNullMap(@NotNull Map<String, Integer> values) {
            }
            record NullableMap(Map<String, Integer> values) {
            }

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(NotNullMap.class, groupType));
            assertEquals("\"values\" (java.util.Map) on class \"" + NotNullMap.class.getName()
                    + "\" can not be null", exception.getMessage());
            assertEquals(groupType, failOnNull.project(NullableMap.class, groupType));
            assertEquals(groupType, defaultFilter.project(NotNullMap.class, groupType));
        }

        @Test
        void notNullMapFieldIsValidWithRequiredColumn() {
            Type value = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_VALUE);
            GroupType groupType = new MessageType("foo",
                    Types.map(REQUIRED).key(mapKey).value(value).named("values"));

            record NotNullMap(@NotNull Map<String, Integer> values) {
            }
            assertEquals(groupType, failOnNull.project(NotNullMap.class, groupType));
        }

        @Test
        void notNullElementFailsWithOptionalElementInThreeLevelList() {
            Type element = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "ids", element));

            record NotNullElement(List<@NotNull Integer> ids) {
            }
            record NullableElement(List<Integer> ids) {
            }

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(NotNullElement.class, groupType));
            assertEquals("\"ids.element\" (java.lang.Integer) on class \"" + NotNullElement.class.getName()
                    + "\" can not be null", exception.getMessage());
            assertEquals(groupType, failOnNull.project(NullableElement.class, groupType));
            assertEquals(groupType, defaultFilter.project(NotNullElement.class, groupType));
        }

        @Test
        void notNullElementIsValidWithRequiredElementInThreeLevelList() {
            Type element = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, ELEMENT);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "ids", element));

            record NotNullElement(List<@NotNull Integer> ids) {
            }
            assertEquals(groupType, failOnNull.project(NotNullElement.class, groupType));
        }

        @Test
        void notNullElementIsValidInTwoLevelList() {
            Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
            GroupType groupType = new MessageType("foo", listType(OPTIONAL, "ids", repeated));

            record NotNullElement(List<@NotNull Integer> ids) {
            }
            assertEquals(groupType, failOnNull.project(NotNullElement.class, groupType));
        }

        @Test
        void notNullRecordElementFailsWithOptionalElement() {
            Type id = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "id");
            Type element = buildGroup(OPTIONAL).addField(id).named(ELEMENT);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "items", element));

            record Item(int id) {
            }
            record NotNullItems(List<@NotNull Item> items) {
            }
            record NullableItems(List<Item> items) {
            }

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(NotNullItems.class, groupType));
            assertEquals("\"items.element\" (" + Item.class.getName() + ") on class \""
                    + NotNullItems.class.getName() + "\" can not be null", exception.getMessage());
            assertEquals(groupType, failOnNull.project(NullableItems.class, groupType));
        }

        @Test
        void notNullNestedListElementFailsWithOptionalElement() {
            Type innerElement = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, ELEMENT);
            GroupType inner = listOfElements(OPTIONAL, ELEMENT, innerElement);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "ids", inner));

            record NotNullInner(List<@NotNull List<Integer>> ids) {
            }
            record NullableInner(List<List<Integer>> ids) {
            }

            assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(NotNullInner.class, groupType));
            assertEquals(groupType, failOnNull.project(NullableInner.class, groupType));
        }

        @Test
        void notNullElementOfNestedListFailsWithOptionalElement() {
            Type innerElement = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
            GroupType inner = listOfElements(REQUIRED, ELEMENT, innerElement);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "ids", inner));

            record NotNullInnerElement(List<List<@NotNull Integer>> ids) {
            }
            record NullableInnerElement(List<List<Integer>> ids) {
            }

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(NotNullInnerElement.class, groupType));
            // The path doesn't include the nesting level, the reported type tells which one fails
            assertEquals("\"ids.element\" (java.lang.Integer) on class \""
                    + NotNullInnerElement.class.getName() + "\" can not be null", exception.getMessage());
            assertEquals(groupType, failOnNull.project(NullableInnerElement.class, groupType));
        }

        @Test
        void notNullMapValueFailsWithOptionalValue() {
            Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
            GroupType groupType = new MessageType("foo",
                    Types.map(OPTIONAL).key(mapKey).value(value).named("values"));

            record NotNullValue(Map<String, @NotNull Integer> values) {
            }
            record NullableValue(Map<String, Integer> values) {
            }

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(NotNullValue.class, groupType));
            assertEquals("\"values.value\" (java.lang.Integer) on class \"" + NotNullValue.class.getName()
                    + "\" can not be null", exception.getMessage());
            assertEquals(groupType, failOnNull.project(NullableValue.class, groupType));
            assertEquals(groupType, defaultFilter.project(NotNullValue.class, groupType));
        }

        @Test
        void notNullMapValueIsValidWithRequiredValue() {
            Type value = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_VALUE);
            GroupType groupType = new MessageType("foo",
                    Types.map(OPTIONAL).key(mapKey).value(value).named("values"));

            record NotNullValue(Map<String, @NotNull Integer> values) {
            }
            assertEquals(groupType, failOnNull.project(NotNullValue.class, groupType));
        }

        @Test
        void notNullRecordMapValueFailsWithOptionalValue() {
            Type id = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "id");
            Type value = buildGroup(OPTIONAL).addField(id).named(MAP_VALUE);
            GroupType groupType = new MessageType("foo",
                    Types.map(OPTIONAL).key(mapKey).value(value).named("values"));

            record Item(int id) {
            }
            record NotNullValue(Map<String, @NotNull Item> values) {
            }

            assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(NotNullValue.class, groupType));
        }

        @Test
        void notNullListAsMapValueFailsWithOptionalValue() {
            Type element = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, ELEMENT);
            GroupType list = listOfElements(OPTIONAL, MAP_VALUE, element);
            GroupType groupType = new MessageType("foo",
                    Types.map(OPTIONAL).key(mapKey).value(list).named("values"));

            record NotNullValue(Map<String, @NotNull List<Integer>> values) {
            }
            record NullableValue(Map<String, List<Integer>> values) {
            }

            assertThrows(RecordTypeConversionException.class,
                    () -> failOnNull.project(NotNullValue.class, groupType));
            assertEquals(groupType, failOnNull.project(NullableValue.class, groupType));
        }

        @Test
        void mapKeyIsAlwaysRequired() {
            Type value = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, MAP_VALUE);
            GroupType groupType = new MessageType("foo",
                    Types.map(OPTIONAL).key(mapKey).value(value).named("values"));

            record NotNullKey(Map<@NotNull String, Integer> values) {
            }
            assertEquals(groupType, failOnNull.project(NotNullKey.class, groupType));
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

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(new MessageType("foo", fieldName, fieldId), filter.project(Main.class, groupType));
        }

        @Test
        void ifFieldIsMissingValidationFails() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge);

            record Main(String id, String name, int age, String missingField) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(CarpetMissingColumnException.class, () -> filter.project(Main.class, groupType));
        }

        @Test
        void ifFieldIsMissingValidationDoesntFailIfIgnoreUnknown() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge);

            record Main(String id, String name, int age, String missingField) {
            }

            SchemaFilter filter = new SchemaFilter(dontFailOnMissingFields, defaultFieldMapper);
            assertEquals(groupType, filter.project(Main.class, groupType));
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

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(CarpetMissingColumnException.class, () -> filter.project(CompositeMain.class, groupType));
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

            SchemaFilter filter = new SchemaFilter(dontFailOnMissingFields, defaultFieldMapper);
            assertEquals(groupType, filter.project(CompositeMain.class, groupType));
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

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(CarpetMissingColumnException.class, () -> filter.project(CompositeMain.class, groupType));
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

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(Main.class, groupType));
        }

        @Test
        void stringIsIncompatibleWithNumeric() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge);

            record Main(String id, int name, int age) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(Main.class, groupType));
        }

        @Test
        void primitiveIsIncompatibleWithList() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge);

            record Main(String id, String name, List<Integer> age) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(Main.class, groupType));
        }

        @Test
        void oneLevelsListIsIncompatibleWithPrimitive() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldAge = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, "ages");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldAge);

            record Main(String id, String name, Integer ages) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(Main.class, groupType));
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

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(Main.class, groupType));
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

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(Main.class, groupType));
        }

        @Test
        void primitiveIsIncompatibleWithMap() {
            Type fieldName = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type fieldId = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type fieldCode = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("code");
            GroupType groupType = new MessageType("foo", fieldName, fieldId, fieldCode);

            record Main(String id, String name, Map<Integer, String> code) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(Main.class, groupType));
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

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertThrows(RecordTypeConversionException.class, () -> filter.project(Main.class, groupType));
        }

        @Test
        void primitiveMapValueIsIncompatibleWithCollection() {
            Type key = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
            Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
            Type values = Types.map(OPTIONAL).key(key).value(value).named("values");
            GroupType groupType = new MessageType("foo", values);

            record Main(Map<String, List<Integer>> values) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, groupType));
            assertEquals("Value of map field values of " + Main.class.getName()
                    + " is declared as a collection, but column 'values' has a primitive value (INT32)",
                    exception.getMessage());
        }

        @Test
        void primitiveMapValueIsIncompatibleWithMap() {
            Type key = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
            Type value = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, MAP_VALUE);
            Type values = Types.map(OPTIONAL).key(key).value(value).named("values");
            GroupType groupType = new MessageType("foo", values);

            record Main(Map<String, Map<String, Integer>> values) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, groupType));
            assertEquals("Value of map field values of " + Main.class.getName()
                    + " is declared as a map, but column 'values' has a primitive value (INT32)",
                    exception.getMessage());
        }

        @Test
        void primitiveListElementIsIncompatibleWithCollection() {
            Type element = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "ids", element));

            record Main(List<List<Integer>> ids) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, groupType));
            assertEquals("Element of list field ids of " + Main.class.getName()
                    + " is declared as a collection, but column 'ids' has a primitive value (INT32)",
                    exception.getMessage());
        }

        @Test
        void primitiveListElementIsIncompatibleWithMap() {
            Type element = new PrimitiveType(OPTIONAL, PrimitiveTypeName.INT32, ELEMENT);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "ids", element));

            record Main(List<Map<String, Integer>> ids) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, groupType));
            assertEquals("Element of list field ids of " + Main.class.getName()
                    + " is declared as a map, but column 'ids' has a primitive value (INT32)",
                    exception.getMessage());
        }

        @Test
        void twoLevelPrimitiveListElementIsIncompatibleWithCollection() {
            Type repeated = new PrimitiveType(REPEATED, PrimitiveTypeName.INT32, ELEMENT);
            GroupType groupType = new MessageType("foo", listType(OPTIONAL, "ids", repeated));

            record Main(List<List<Integer>> ids) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, groupType));
            assertEquals("Element of list field ids of " + Main.class.getName()
                    + " is declared as a collection, but column 'ids' has a primitive value (INT32)",
                    exception.getMessage());
        }

        @Test
        void recordListElementIsIncompatibleWithCollection() {
            Type id = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "id");
            Type element = buildGroup(OPTIONAL).addField(id).named(ELEMENT);
            GroupType groupType = new MessageType("foo", listOfElements(OPTIONAL, "items", element));

            record Main(List<List<Integer>> items) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, groupType));
            assertEquals("Element of list field items of " + Main.class.getName()
                    + " is declared as a collection, but column 'items' has a group value that is neither a list nor a map",
                    exception.getMessage());
        }

        @Test
        void recordMapValueIsIncompatibleWithCollection() {
            Type key = Types.primitive(BINARY, REQUIRED).as(stringType()).named(MAP_KEY);
            Type id = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "id");
            Type value = buildGroup(OPTIONAL).addField(id).named(MAP_VALUE);
            Type values = Types.map(OPTIONAL).key(key).value(value).named("values");
            GroupType groupType = new MessageType("foo", values);

            record Main(Map<String, List<Integer>> values) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, groupType));
            assertEquals("Value of map field values of " + Main.class.getName()
                    + " is declared as a collection, but column 'values' has a group value that is neither a list nor a map",
                    exception.getMessage());
        }

    }

    @Nested
    class GroupToMapConversion {

        @Test
        void rootAsMap() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type childField1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type childField2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType childGroupType = new GroupType(OPTIONAL, "child", childField1, childField2);
            GroupType groupType = new MessageType("foo", field1, childGroupType);

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filter.project(Map.class, groupType));
        }

        @Test
        void compositeChild() {
            Type field1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
            Type childField1 = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("id");
            Type childField2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age");
            GroupType childGroupType = new GroupType(OPTIONAL, "child", childField1, childField2);
            GroupType groupType = new MessageType("foo", field1, childGroupType);

            record CompositeMain(String name, Map<String, Object> child) {
            }

            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);
            assertEquals(groupType, filter.project(CompositeMain.class, groupType));
        }

    }

    @Nested
    class SnakeCaseConversion {

        private final ColumnToFieldMapper noSnakeCaseMap = new ColumnToFieldMapper(FIELD_NAME);
        private final ColumnToFieldMapper snakeCaseMap = new ColumnToFieldMapper(SNAKE_CASE);

        @Test
        void canNotMapSnakeCaseColumnNameIfDisabled() {

            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "some_value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, noSnakeCaseMap);

            record CamelCaseField(int someValue) {
            }

            assertThrows(CarpetMissingColumnException.class, () -> filter.project(CamelCaseField.class, groupType));
        }

        @Test
        void mapSnakeCaseColumnNameWhenEnabled() {

            Type field = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "some_value");
            GroupType groupType = new MessageType("foo", field);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, snakeCaseMap);

            record CamelCaseField(int someValue) {
            }

            assertEquals(groupType, filter.project(CamelCaseField.class, groupType));
        }

        @Test
        void priorityOnMatchingColumns() {

            Type field1 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "some_value");
            Type field2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, "someValue");
            GroupType groupType = new MessageType("foo", field1, field2);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record MixedValues(int some_value, double someValue) {
            }

            assertEquals(groupType, filter.project(MixedValues.class, groupType));
        }

        @Test
        void priorityOnAliasedFields() {

            Type field1 = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "some_value");
            Type field2 = new PrimitiveType(REQUIRED, PrimitiveTypeName.DOUBLE, "someValue");
            GroupType groupType = new MessageType("foo", field1, field2);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, defaultFieldMapper);

            record MixedValues(@Alias("some_value") int foo, @Alias("someValue") double bar) {
            }

            assertEquals(groupType, filter.project(MixedValues.class, groupType));
        }

    }

    @Nested
    class SeveralFieldsMappedToTheSameColumn {

        private final Type name = Types.primitive(BINARY, OPTIONAL).as(stringType()).named("name");
        private final GroupType groupType = new MessageType("foo", name);

        @Test
        void aliasAndFieldNameOfAnotherFieldFail() {
            SchemaFilter filter = new SchemaFilter(dontFailOnMissingFields, defaultFieldMapper);

            record Main(String name, @Alias("name") String other) {
            }

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, groupType));
            assertEquals("Fields 'other' and 'name' of " + Main.class.getName()
                    + " are mapped to the same column 'name'", exception.getMessage());
        }

        @Test
        void twoAliasesToTheSameColumnFail() {
            SchemaFilter filter = new SchemaFilter(dontFailOnMissingFields, defaultFieldMapper);

            record Main(@Alias("name") String first, @Alias("name") String second) {
            }

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, groupType));
            assertEquals("Fields 'first' and 'second' of " + Main.class.getName()
                    + " are mapped to the same column 'name'", exception.getMessage());
        }

        @Test
        void camelCaseAndSnakeCaseFieldsToTheSameColumnFailWithBestEffort() {
            Type column = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "some_value");
            GroupType snakeCaseSchema = new MessageType("foo", column);
            SchemaFilter filter = new SchemaFilter(dontFailOnMissingFields,
                    new ColumnToFieldMapper(BEST_EFFORT));

            record Main(int some_value, int someValue) {
            }

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> filter.project(Main.class, snakeCaseSchema));
            assertEquals("Fields 'some_value' and 'someValue' of " + Main.class.getName()
                    + " are mapped to the same column 'some_value'", exception.getMessage());
        }

        @Test
        void conflictInNestedRecordFails() {
            Type id = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "id");
            Type child = buildGroup(OPTIONAL).addField(id).named("child");
            GroupType nested = new MessageType("foo", child);
            SchemaFilter filter = new SchemaFilter(dontFailOnMissingFields, defaultFieldMapper);

            record Child(int id, @Alias("id") int other) {
            }
            record Main(Child child) {
            }

            assertThrows(RecordTypeConversionException.class, () -> filter.project(Main.class, nested));
        }

        @Test
        void differentColumnsAreNotAConflict() {
            Type first = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "some_value");
            Type second = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "someValue");
            GroupType both = new MessageType("foo", first, second);
            SchemaFilter filter = new SchemaFilter(defaultReadConfig, new ColumnToFieldMapper(BEST_EFFORT));

            record Main(int some_value, int someValue) {
            }

            assertEquals(both, filter.project(Main.class, both));
        }

    }
}
