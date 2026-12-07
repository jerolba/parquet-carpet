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
package com.jerolba.carpet.impl.write;

import static com.jerolba.carpet.TimeUnit.MICROS;
import static com.jerolba.carpet.TimeUnit.MILLIS;
import static com.jerolba.carpet.TimeUnit.NANOS;
import static com.jerolba.carpet.impl.write.DecimalConfig.decimalConfig;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Locale.Category;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.variant.Variant;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.Polygon;

import com.jerolba.carpet.AnnotatedLevels;
import com.jerolba.carpet.ColumnNamingStrategy;
import com.jerolba.carpet.RecordTypeConversionException;
import com.jerolba.carpet.TimeUnit;
import com.jerolba.carpet.annotation.Alias;
import com.jerolba.carpet.annotation.FieldId;
import com.jerolba.carpet.annotation.NotNull;
import com.jerolba.carpet.annotation.ParquetBson;
import com.jerolba.carpet.annotation.ParquetEnum;
import com.jerolba.carpet.annotation.ParquetGeography;
import com.jerolba.carpet.annotation.ParquetGeography.EdgeAlgorithm;
import com.jerolba.carpet.annotation.ParquetGeometry;
import com.jerolba.carpet.annotation.ParquetJson;
import com.jerolba.carpet.annotation.ParquetString;
import com.jerolba.carpet.annotation.PrecisionScale;
import com.jerolba.carpet.impl.NullabilityAnnotations;

class JavaRecord2SchemaTest {

    private final ColumnNamingStrategy defaultNaming = ColumnNamingStrategy.FIELD_NAME;
    private final TimeUnit defaultTimeUnit = MILLIS;
    private final CarpetWriteConfiguration default3Levels = new CarpetWriteConfiguration(AnnotatedLevels.THREE,
            defaultNaming, defaultTimeUnit, null);
    private final JavaRecord2Schema defaultConfigSchema = new JavaRecord2Schema(default3Levels);

    @Test
    void simpleRecordTest() {
        record SimpleRecord(long id, String name) {
        }

        MessageType schema = defaultConfigSchema.createSchema(SimpleRecord.class);
        String expected = """
                message SimpleRecord {
                  required int64 id;
                  optional binary name (STRING);
                }
                """;
        assertEquals(expected, schema.toString());
    }

    @Test
    void privitiveTypesRecordTest() {
        record PrimitiveTypesRecord(long longValue, int intValue, float floatValue, double doubleValue,
                short shortValue, byte byteValue, boolean booleanValue) {
        }

        MessageType schema = defaultConfigSchema.createSchema(PrimitiveTypesRecord.class);
        String expected = """
                message PrimitiveTypesRecord {
                  required int64 longValue;
                  required int32 intValue;
                  required float floatValue;
                  required double doubleValue;
                  required int32 shortValue (INTEGER(16,true));
                  required int32 byteValue (INTEGER(8,true));
                  required boolean booleanValue;
                }
                """;
        assertEquals(expected, schema.toString());
    }

    @Test
    void privitiveObjectsTypesRecordTest() {
        record PrimitiveObjectsTypesRecord(Long longValue, Integer intValue, Float floatValue, Double doubleValue,
                Short shortValue, Byte byteValue, Boolean booleanValue) {
        }

        MessageType schema = defaultConfigSchema.createSchema(PrimitiveObjectsTypesRecord.class);
        String expected = """
                message PrimitiveObjectsTypesRecord {
                  optional int64 longValue;
                  optional int32 intValue;
                  optional float floatValue;
                  optional double doubleValue;
                  optional int32 shortValue (INTEGER(16,true));
                  optional int32 byteValue (INTEGER(8,true));
                  optional boolean booleanValue;
                }
                """;
        assertEquals(expected, schema.toString());
    }

    @Test
    void notNullFieldRecordTest() {
        record NotNullFieldRecord(@NotNull Long id, @NotNull String name) {
        }

        MessageType schema = defaultConfigSchema.createSchema(NotNullFieldRecord.class);
        String expected = """
                message NotNullFieldRecord {
                  required int64 id;
                  required binary name (STRING);
                }
                """;
        assertEquals(expected, schema.toString());
    }

    @Test
    void notNullAnnotationsDeclaredOnlyOnTheTypeAreRecognized() {
        record Customer(@NotNull String name, @NullabilityAnnotations.NonNull String email,
                @NullabilityAnnotations.NotNull String code, String nickname) {
        }

        MessageType schema = defaultConfigSchema.createSchema(Customer.class);
        String expected = """
                message Customer {
                  required binary name (STRING);
                  required binary email (STRING);
                  required binary code (STRING);
                  optional binary nickname (STRING);
                }
                """;
        assertEquals(expected, schema.toString());
    }

    @Test
    void binaryAsStringRecordTest() {
        record SimpleRecord(long id, @ParquetString Binary name) {
        }

        MessageType schema = defaultConfigSchema.createSchema(SimpleRecord.class);

        String expected = """
                message SimpleRecord {
                  required int64 id;
                  optional binary name (STRING);
                }
                """;
        assertEquals(expected, schema.toString());
    }

    @Test
    void unannotatedBinaryHasNoLogicalType() {
        record SimpleRecord(long id, Binary data) {
        }

        MessageType schema = defaultConfigSchema.createSchema(SimpleRecord.class);

        String expected = """
                message SimpleRecord {
                  required int64 id;
                  optional binary data;
                }
                """;
        assertEquals(expected, schema.toString());
    }

    @Nested
    class JsonType {

        @Test
        void jsonFieldFromString() {
            record JsonRecord(long id, @ParquetJson String value) {
            }
            MessageType schema = defaultConfigSchema.createSchema(JsonRecord.class);
            String expected = """
                    message JsonRecord {
                      required int64 id;
                      optional binary value (JSON);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void notNullJsonFieldFromString() {
            record JsonRecord(long id, @ParquetJson @NotNull String value) {
            }

            MessageType schema = defaultConfigSchema.createSchema(JsonRecord.class);
            String expected = """
                    message JsonRecord {
                      required int64 id;
                      required binary value (JSON);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void jsonFieldFromBinary() {
            record JsonRecord(long id, @ParquetJson Binary value) {
            }
            MessageType schema = defaultConfigSchema.createSchema(JsonRecord.class);
            String expected = """
                    message JsonRecord {
                      required int64 id;
                      optional binary value (JSON);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void notNullJsonFieldFromBinary() {
            record JsonRecord(long id, @ParquetJson @NotNull Binary value) {
            }

            MessageType schema = defaultConfigSchema.createSchema(JsonRecord.class);
            String expected = """
                    message JsonRecord {
                      required int64 id;
                      required binary value (JSON);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

    }

    @Nested
    class BsonType {

        @Test
        void bsonFieldFromBinary() {
            record BsonRecord(long id, @ParquetBson Binary value) {
            }
            MessageType schema = defaultConfigSchema.createSchema(BsonRecord.class);
            String expected = """
                    message BsonRecord {
                      required int64 id;
                      optional binary value (BSON);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void notNullBsonFieldFromBinary() {
            record BsonRecord(long id, @ParquetBson @NotNull Binary value) {
            }

            MessageType schema = defaultConfigSchema.createSchema(BsonRecord.class);
            String expected = """
                    message BsonRecord {
                      required int64 id;
                      required binary value (BSON);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

    }

    @Nested
    class GeometryType {

        @Nested
        class FromBinary {

            @Test
            void geometryFieldFromBinaryWithoutCsr() {
                record GeometryRecord(long id, @ParquetGeometry Binary value) {
                }
                MessageType schema = defaultConfigSchema.createSchema(GeometryRecord.class);
                String expected = """
                        message GeometryRecord {
                          required int64 id;
                          optional binary value (GEOMETRY);
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void notNullGeometryFieldFromBinary() {
                record GeometryRecord(long id, @ParquetGeometry @NotNull Binary value) {
                }

                MessageType schema = defaultConfigSchema.createSchema(GeometryRecord.class);
                String expected = """
                        message GeometryRecord {
                          required int64 id;
                          required binary value (GEOMETRY);
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void geometryFieldFromBinaryWithSridCsr() {
                record GeometryRecord(long id, @ParquetGeometry("srid:5070") Binary value) {
                }
                MessageType schema = defaultConfigSchema.createSchema(GeometryRecord.class);
                String expected = """
                        message GeometryRecord {
                          required int64 id;
                          optional binary value (GEOMETRY(srid:5070));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void geometryFieldFromBinaryWithProjjsonCsr() {
                record GeometryRecord(long id, @ParquetGeometry("projjson:projjson_epsg_5070") Binary value) {
                }
                MessageType schema = defaultConfigSchema.createSchema(GeometryRecord.class);
                String expected = """
                        message GeometryRecord {
                          required int64 id;
                          optional binary value (GEOMETRY(projjson:projjson_epsg_5070));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

        }

        @Nested
        class FromJts {

            @Test
            void geometryFieldWithoutCsr() {
                record GeometryRecord(long id, @ParquetGeometry Geometry value) {
                }
                MessageType schema = defaultConfigSchema.createSchema(GeometryRecord.class);
                String expected = """
                        message GeometryRecord {
                          required int64 id;
                          optional binary value (GEOMETRY);
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void notNullGeometryFieldFromGeometry() {
                record GeometryRecord(long id, @ParquetGeometry @NotNull Geometry value) {
                }

                MessageType schema = defaultConfigSchema.createSchema(GeometryRecord.class);
                String expected = """
                        message GeometryRecord {
                          required int64 id;
                          required binary value (GEOMETRY);
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void geometryFieldFromGeometryWithSridCsr() {
                record GeometryRecord(long id, @ParquetGeometry("srid:5070") Geometry value) {
                }
                MessageType schema = defaultConfigSchema.createSchema(GeometryRecord.class);
                String expected = """
                        message GeometryRecord {
                          required int64 id;
                          optional binary value (GEOMETRY(srid:5070));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void geometryFieldFromGeometryWithProjjsonCsr() {
                record GeometryRecord(long id, @ParquetGeometry("projjson:projjson_epsg_5070") Geometry value) {
                }
                MessageType schema = defaultConfigSchema.createSchema(GeometryRecord.class);
                String expected = """
                        message GeometryRecord {
                          required int64 id;
                          optional binary value (GEOMETRY(projjson:projjson_epsg_5070));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

        }
    }

    @Nested
    class GeographyType {

        @Nested
        class FromBinary {

            @Test
            void geographyFieldFromBinaryWithoutAnnotatedValues() {
                record GeographyRecord(long id, @ParquetGeography Binary value) {
                }
                MessageType schema = defaultConfigSchema.createSchema(GeographyRecord.class);
                String expected = """
                        message GeographyRecord {
                          required int64 id;
                          optional binary value (GEOGRAPHY);
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void notNullGeographyFieldFromBinary() {
                record GeographyRecord(long id, @ParquetGeography @NotNull Binary value) {
                }

                MessageType schema = defaultConfigSchema.createSchema(GeographyRecord.class);
                String expected = """
                        message GeographyRecord {
                          required int64 id;
                          required binary value (GEOGRAPHY);
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void geographyFieldFromBinaryWithSridCsrConfiguresDefaultAlgorithm() {
                record GeographyRecord(long id, @ParquetGeography(crs = "srid:5070") Binary value) {
                }
                MessageType schema = defaultConfigSchema.createSchema(GeographyRecord.class);
                String expected = """
                        message GeographyRecord {
                          required int64 id;
                          optional binary value (GEOGRAPHY(srid:5070,SPHERICAL));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void geographyFieldFromBinaryWithAlgorithmConfiguresDefaultCrs() {
                record GeographyRecord(long id, @ParquetGeography(algorithm = EdgeAlgorithm.ANDOYER) Binary value) {
                }
                MessageType schema = defaultConfigSchema.createSchema(GeographyRecord.class);
                String expected = """
                        message GeographyRecord {
                          required int64 id;
                          optional binary value (GEOGRAPHY(OGC:CRS84,ANDOYER));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }
        }

        @Nested
        class FromJts {

            @Test
            void geographyFieldFromGeometryWithoutAnnotatedValues() {
                record GeographyRecord(long id, @ParquetGeography Geometry value) {
                }
                MessageType schema = defaultConfigSchema.createSchema(GeographyRecord.class);
                String expected = """
                        message GeographyRecord {
                          required int64 id;
                          optional binary value (GEOGRAPHY);
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void notNullGeographyFieldFromGeometry() {
                record GeographyRecord(long id, @ParquetGeography @NotNull Geometry value) {
                }

                MessageType schema = defaultConfigSchema.createSchema(GeographyRecord.class);
                String expected = """
                        message GeographyRecord {
                          required int64 id;
                          required binary value (GEOGRAPHY);
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void geographyFieldFromGeometryWithSridCsrConfiguresDefaultAlgorithm() {
                record GeographyRecord(long id, @ParquetGeography(crs = "srid:5070") Geometry value) {
                }
                MessageType schema = defaultConfigSchema.createSchema(GeographyRecord.class);
                String expected = """
                        message GeographyRecord {
                          required int64 id;
                          optional binary value (GEOGRAPHY(srid:5070,SPHERICAL));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void geographyFieldFromGeometryWithAlgorithmConfiguresDefaultCrs() {
                record GeographyRecord(long id,
                        @ParquetGeography(algorithm = EdgeAlgorithm.ANDOYER) Geometry value) {
                }
                MessageType schema = defaultConfigSchema.createSchema(GeographyRecord.class);
                String expected = """
                        message GeographyRecord {
                          required int64 id;
                          optional binary value (GEOGRAPHY(OGC:CRS84,ANDOYER));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }
        }
    }

    @Test
    void canMapAnyGeometrySubtype() {
        record GeometryRecord(long id, @ParquetGeometry Polygon value) {
        }
        MessageType schema = defaultConfigSchema.createSchema(GeometryRecord.class);
        String expected = """
                message GeometryRecord {
                  required int64 id;
                  optional binary value (GEOMETRY);
                }
                """;
        assertEquals(expected, schema.toString());
    }

    @Test
    void jtsGeometryFieldMustBeAnnotated() {
        record GeometryRecord(long id, Geometry value) {
        }
        assertThrows(RecordTypeConversionException.class,
                () -> defaultConfigSchema.createSchema(GeometryRecord.class),
                "JTS Geometry field must be annotated with @ParquetGeometry or @ParquetGeography");
    }

    @Nested
    class VariantSupport {

        @Test
        void recordWithVariant() {
            record RecordWithVariant(long id, Variant data) {
            }

            MessageType schema = defaultConfigSchema.createSchema(RecordWithVariant.class);
            String expected = """
                    message RecordWithVariant {
                      required int64 id;
                      optional group data (VARIANT(1)) {
                        required binary metadata;
                        required binary value;
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void recordWithNotNullVariant() {
            record RecordWithVariant(long id, @NotNull Variant data) {
            }

            MessageType schema = defaultConfigSchema.createSchema(RecordWithVariant.class);
            String expected = """
                    message RecordWithVariant {
                      required int64 id;
                      required group data (VARIANT(1)) {
                        required binary metadata;
                        required binary value;
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }
    }

    @Nested
    class DecimalConfiguration {

        CarpetWriteConfiguration config = new CarpetWriteConfiguration(AnnotatedLevels.THREE,
                defaultNaming, defaultTimeUnit, decimalConfig().withPrecisionAndScale(20, 4));
        JavaRecord2Schema globalConfigSchema = new JavaRecord2Schema(config);

        @Test
        void recordField() {
            record RecordFieldDecimal(BigDecimal value) {
            }

            MessageType schema = globalConfigSchema.createSchema(RecordFieldDecimal.class);
            String expected = """
                    message RecordFieldDecimal {
                      optional binary value (DECIMAL(20,4));
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void intPrecision() {
            record RecordFieldDecimal(BigDecimal value) {
            }

            CarpetWriteConfiguration intPrecisionConfig = new CarpetWriteConfiguration(AnnotatedLevels.THREE,
                    defaultNaming, defaultTimeUnit, decimalConfig().withPrecisionAndScale(9, 4));
            JavaRecord2Schema globalConfigSchema = new JavaRecord2Schema(intPrecisionConfig);

            MessageType schema = globalConfigSchema.createSchema(RecordFieldDecimal.class);
            String expected = """
                    message RecordFieldDecimal {
                      optional int32 value (DECIMAL(9,4));
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void longPrecision() {
            record RecordFieldDecimal(BigDecimal value) {
            }

            CarpetWriteConfiguration longPrecisionConfig = new CarpetWriteConfiguration(AnnotatedLevels.THREE,
                    defaultNaming, defaultTimeUnit, decimalConfig().withPrecisionAndScale(18, 8));
            JavaRecord2Schema globalConfigSchema = new JavaRecord2Schema(longPrecisionConfig);

            MessageType schema = globalConfigSchema.createSchema(RecordFieldDecimal.class);
            String expected = """
                    message RecordFieldDecimal {
                      optional int64 value (DECIMAL(18,8));
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void invalidConfig() {
            assertThrowsExactly(IllegalArgumentException.class, () -> decimalConfig().withPrecisionAndScale(0, 8));
            assertThrowsExactly(IllegalArgumentException.class, () -> decimalConfig().withPrecisionAndScale(10, -1));
            assertThrowsExactly(IllegalArgumentException.class, () -> decimalConfig().withPrecisionAndScale(12, 13));
        }

        @Test
        void collectionValue() {
            record CollectionDecimalValue(List<BigDecimal> value) {
            }

            MessageType schema = globalConfigSchema.createSchema(CollectionDecimalValue.class);
            String expected = """
                    message CollectionDecimalValue {
                      optional group value (LIST) {
                        repeated group list {
                          optional binary element (DECIMAL(20,4));
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedCollectionValue() {
            record NestedCollectionDecimalValue(List<List<BigDecimal>> value) {
            }

            MessageType schema = globalConfigSchema.createSchema(NestedCollectionDecimalValue.class);
            String expected = """
                    message NestedCollectionDecimalValue {
                      optional group value (LIST) {
                        repeated group list {
                          optional group element (LIST) {
                            repeated group list {
                              optional binary element (DECIMAL(20,4));
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void mapKeyAndValue() {
            record MapKeyValueDecimals(Map<BigDecimal, BigDecimal> value) {
            }

            MessageType schema = globalConfigSchema.createSchema(MapKeyValueDecimals.class);
            String expected = """
                    message MapKeyValueDecimals {
                      optional group value (MAP) {
                        repeated group key_value {
                          required binary key (DECIMAL(20,4));
                          optional binary value (DECIMAL(20,4));
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedMapKeyAndValue() {
            record NestedMapKeyValueDecimal(Map<BigDecimal, Map<BigDecimal, BigDecimal>> value) {
            }

            MessageType schema = globalConfigSchema.createSchema(NestedMapKeyValueDecimal.class);
            String expected = """
                    message NestedMapKeyValueDecimal {
                      optional group value (MAP) {
                        repeated group key_value {
                          required binary key (DECIMAL(20,4));
                          optional group value (MAP) {
                            repeated group key_value {
                              required binary key (DECIMAL(20,4));
                              optional binary value (DECIMAL(20,4));
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

    }

    @Nested
    class PrecionAndScaleAnnotation {

        CarpetWriteConfiguration config = new CarpetWriteConfiguration(AnnotatedLevels.THREE,
                defaultNaming, defaultTimeUnit, null);
        JavaRecord2Schema globalConfigSchema = new JavaRecord2Schema(config);

        @Test
        void recordField() {
            record RecordFieldDecimal(@PrecisionScale(precision = 20, scale = 4) BigDecimal value) {
            }

            MessageType schema = globalConfigSchema.createSchema(RecordFieldDecimal.class);
            String expected = """
                    message RecordFieldDecimal {
                      optional binary value (DECIMAL(20,4));
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void intPrecision() {
            record RecordFieldDecimal(@PrecisionScale(precision = 9, scale = 4) BigDecimal value) {
            }

            MessageType schema = globalConfigSchema.createSchema(RecordFieldDecimal.class);
            String expected = """
                    message RecordFieldDecimal {
                      optional int32 value (DECIMAL(9,4));
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void longPrecision() {
            record RecordFieldDecimal(@PrecisionScale(precision = 18, scale = 8) BigDecimal value) {
            }

            MessageType schema = globalConfigSchema.createSchema(RecordFieldDecimal.class);
            String expected = """
                    message RecordFieldDecimal {
                      optional int64 value (DECIMAL(18,8));
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void invalidConfig() {
            assertThrowsExactly(IllegalArgumentException.class, () -> {
                record RecordFieldDecimal(@PrecisionScale(precision = 0, scale = 8) BigDecimal value) {
                }
                globalConfigSchema.createSchema(RecordFieldDecimal.class);

            });
            assertThrowsExactly(IllegalArgumentException.class, () -> {
                record RecordFieldDecimal(@PrecisionScale(precision = 10, scale = -1) BigDecimal value) {
                }
                globalConfigSchema.createSchema(RecordFieldDecimal.class);

            });
            assertThrowsExactly(IllegalArgumentException.class, () -> {
                record RecordFieldDecimal(@PrecisionScale(precision = 12, scale = 13) BigDecimal value) {
                }
                globalConfigSchema.createSchema(RecordFieldDecimal.class);
            });
        }

        @Test
        void collectionValue() {
            record CollectionDecimalValue(List<@PrecisionScale(precision = 20, scale = 4) BigDecimal> value) {
            }

            MessageType schema = globalConfigSchema.createSchema(CollectionDecimalValue.class);
            String expected = """
                    message CollectionDecimalValue {
                      optional group value (LIST) {
                        repeated group list {
                          optional binary element (DECIMAL(20,4));
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedCollectionValue() {
            record NestedCollectionDecimalValue(
                    List<List<@PrecisionScale(precision = 20, scale = 4) BigDecimal>> value) {
            }

            MessageType schema = globalConfigSchema.createSchema(NestedCollectionDecimalValue.class);
            String expected = """
                    message NestedCollectionDecimalValue {
                      optional group value (LIST) {
                        repeated group list {
                          optional group element (LIST) {
                            repeated group list {
                              optional binary element (DECIMAL(20,4));
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void mapKeyAndValue() {
            record MapKeyValueDecimals(
                    Map<@PrecisionScale(precision = 16, scale = 2) BigDecimal, @PrecisionScale(precision = 28, scale = 6) BigDecimal> value) {
            }

            MessageType schema = globalConfigSchema.createSchema(MapKeyValueDecimals.class);
            String expected = """
                    message MapKeyValueDecimals {
                      optional group value (MAP) {
                        repeated group key_value {
                          required int64 key (DECIMAL(16,2));
                          optional binary value (DECIMAL(28,6));
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedMapKeyAndValue() {
            record NestedMapKeyValueDecimal(
                    Map<@PrecisionScale(precision = 16, scale = 2) BigDecimal, Map<@PrecisionScale(precision = 20, scale = 4) BigDecimal, @PrecisionScale(precision = 24, scale = 6) BigDecimal>> value) {
            }

            MessageType schema = globalConfigSchema.createSchema(NestedMapKeyValueDecimal.class);
            String expected = """
                    message NestedMapKeyValueDecimal {
                      optional group value (MAP) {
                        repeated group key_value {
                          required int64 key (DECIMAL(16,2));
                          optional group value (MAP) {
                            repeated group key_value {
                              required binary key (DECIMAL(20,4));
                              optional binary value (DECIMAL(24,6));
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

    }

    @Test
    void dateTypesRecordTest() {
        record DateTypesRecord(LocalDate localDate, LocalTime localTime, Instant instant, LocalDateTime localDateTime) {
        }

        MessageType schema = defaultConfigSchema.createSchema(DateTypesRecord.class);
        String expected = """
                message DateTypesRecord {
                  optional int32 localDate (DATE);
                  optional int32 localTime (TIME(MILLIS,true));
                  optional int64 instant (TIMESTAMP(MILLIS,true));
                  optional int64 localDateTime (TIMESTAMP(MILLIS,false));
                }
                """;
        assertEquals(expected, schema.toString());
    }

    @Nested
    class TimeDefinition {

        record TimeRecord(LocalTime localTime) {
        }

        @Test
        void millis() {
            var cfg = new CarpetWriteConfiguration(AnnotatedLevels.THREE, defaultNaming, MILLIS, null);
            var schemaMapper = new JavaRecord2Schema(cfg);
            MessageType schema = schemaMapper.createSchema(TimeRecord.class);
            String expected = """
                    message TimeRecord {
                      optional int32 localTime (TIME(MILLIS,true));
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void micros() {
            var cfg = new CarpetWriteConfiguration(AnnotatedLevels.THREE, defaultNaming, MICROS, null);
            var schemaMapper = new JavaRecord2Schema(cfg);
            MessageType schema = schemaMapper.createSchema(TimeRecord.class);
            String expected = """
                    message TimeRecord {
                      optional int64 localTime (TIME(MICROS,true));
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nanos() {
            var cfg = new CarpetWriteConfiguration(AnnotatedLevels.THREE, defaultNaming, NANOS, null);
            var schemaMapper = new JavaRecord2Schema(cfg);
            MessageType schema = schemaMapper.createSchema(TimeRecord.class);
            String expected = """
                    message TimeRecord {
                      optional int64 localTime (TIME(NANOS,true));
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

    }

    @Nested
    class TimeStampDefinition {

        @Nested
        class InstantDefinition {

            record TimeStampRecord(Instant instant) {
            }

            @Test
            void millis() {
                var cfg = new CarpetWriteConfiguration(AnnotatedLevels.THREE, defaultNaming, MILLIS, null);
                var schemaMapper = new JavaRecord2Schema(cfg);
                MessageType schema = schemaMapper.createSchema(TimeStampRecord.class);
                String expected = """
                        message TimeStampRecord {
                          optional int64 instant (TIMESTAMP(MILLIS,true));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void micros() {
                var cfg = new CarpetWriteConfiguration(AnnotatedLevels.THREE, defaultNaming, MICROS, null);
                var schemaMapper = new JavaRecord2Schema(cfg);
                MessageType schema = schemaMapper.createSchema(TimeStampRecord.class);
                String expected = """
                        message TimeStampRecord {
                          optional int64 instant (TIMESTAMP(MICROS,true));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void nanos() {
                var cfg = new CarpetWriteConfiguration(AnnotatedLevels.THREE, defaultNaming, NANOS, null);
                var schemaMapper = new JavaRecord2Schema(cfg);
                MessageType schema = schemaMapper.createSchema(TimeStampRecord.class);
                String expected = """
                        message TimeStampRecord {
                          optional int64 instant (TIMESTAMP(NANOS,true));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }
        }

        @Nested
        class LocalDateTimeDefinition {

            record TimeStampRecord(LocalDateTime localdDateTime) {
            }

            @Test
            void millis() {
                var cfg = new CarpetWriteConfiguration(AnnotatedLevels.THREE, defaultNaming, MILLIS, null);
                var schemaMapper = new JavaRecord2Schema(cfg);
                MessageType schema = schemaMapper.createSchema(TimeStampRecord.class);
                String expected = """
                        message TimeStampRecord {
                          optional int64 localdDateTime (TIMESTAMP(MILLIS,false));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void micros() {
                var cfg = new CarpetWriteConfiguration(AnnotatedLevels.THREE, defaultNaming, MICROS, null);
                var schemaMapper = new JavaRecord2Schema(cfg);
                MessageType schema = schemaMapper.createSchema(TimeStampRecord.class);
                String expected = """
                        message TimeStampRecord {
                          optional int64 localdDateTime (TIMESTAMP(MICROS,false));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void nanos() {
                var cfg = new CarpetWriteConfiguration(AnnotatedLevels.THREE, defaultNaming, NANOS, null);
                var schemaMapper = new JavaRecord2Schema(cfg);
                MessageType schema = schemaMapper.createSchema(TimeStampRecord.class);
                String expected = """
                        message TimeStampRecord {
                          optional int64 localdDateTime (TIMESTAMP(NANOS,false));
                        }
                        """;
                assertEquals(expected, schema.toString());
            }
        }
    }

    @Nested
    class SimpleComposition {

        private final JavaRecord2Schema schemaFactory = defaultConfigSchema;

        @Test
        void simpleParentChildRecordTest() {
            record ChildRecord(String key, int value) {
            }
            record ParentRecord(long id, String name, ChildRecord foo) {
            }

            MessageType schema = schemaFactory.createSchema(ParentRecord.class);
            String expected = """
                    message ParentRecord {
                      required int64 id;
                      optional binary name (STRING);
                      optional group foo {
                        optional binary key (STRING);
                        required int32 value;
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void notNullChildRecordTest() {
            record ChildRecord(String key, int value) {
            }
            record NotNullChildRecord(long id, String name, @NotNull @Alias("bar") ChildRecord foo) {
            }

            MessageType schema = schemaFactory.createSchema(NotNullChildRecord.class);
            String expected = """
                    message NotNullChildRecord {
                      required int64 id;
                      optional binary name (STRING);
                      required group bar {
                        optional binary key (STRING);
                        required int32 value;
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void recursivityIsNotAllowed() {
            record Recursive(long id, String name, Recursive child) {
            }

            assertThrows(RecordTypeConversionException.class, () -> schemaFactory.createSchema(Recursive.class));
        }

        public record RecursiveChild(String name, RecursiveTransitive child) {
        }

        public record RecursiveTransitive(long id, String name, RecursiveChild child) {
        }

        @Test
        void transitiveRecursivityIsNotAllowed() {
            assertThrows(RecordTypeConversionException.class,
                    () -> schemaFactory.createSchema(RecursiveTransitive.class));
        }

        @Test
        void genericAreNotAllowed() {
            record WithGeneric<T>(String name, T child) {
            }

            assertThrows(RecordTypeConversionException.class, () -> schemaFactory.createSchema(WithGeneric.class));
        }

        @Test
        void recordIsNotAllowed() {
            record WithRecord(String name, Record child) {
            }

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> schemaFactory.createSchema(WithRecord.class));
            assertEquals(
                    "Field 'child' not supported because it is declared as java.lang.Record and must be a concrete Record type",
                    exception.getMessage());
        }

    }

    @Nested
    class EnumTypes {

        enum Status {
            ACTIVE, INACTIVE, DELETED
        }

        @Test
        void withEnum() {
            record WithEnum(long id, String name, Status status) {
            }

            MessageType schema = defaultConfigSchema.createSchema(WithEnum.class);
            String expected = """
                    message WithEnum {
                      required int64 id;
                      optional binary name (STRING);
                      optional binary status (ENUM);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void withNotNullEnum() {
            record WithNotNullEnum(long id, String name, @NotNull @Alias("state") Status status) {
            }

            MessageType schema = defaultConfigSchema.createSchema(WithNotNullEnum.class);
            String expected = """
                    message WithNotNullEnum {
                      required int64 id;
                      optional binary name (STRING);
                      required binary state (ENUM);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void enumAsString() {
            record WithStringEnum(long id, String name, @ParquetString Status status) {
            }

            MessageType schema = defaultConfigSchema.createSchema(WithStringEnum.class);
            String expected = """
                    message WithStringEnum {
                      required int64 id;
                      optional binary name (STRING);
                      optional binary status (STRING);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void stringAsEnum() {
            record WithStringEnum(long id, String name, @ParquetEnum String status) {
            }

            MessageType schema = defaultConfigSchema.createSchema(WithStringEnum.class);
            String expected = """
                    message WithStringEnum {
                      required int64 id;
                      optional binary name (STRING);
                      optional binary status (ENUM);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void binaryAsEnum() {
            record WithBinaryEnum(long id, String name, @ParquetEnum Binary status) {
            }

            MessageType schema = defaultConfigSchema.createSchema(WithBinaryEnum.class);
            String expected = """
                    message WithBinaryEnum {
                      required int64 id;
                      optional binary name (STRING);
                      optional binary status (ENUM);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

    }

    @Nested
    class UuidTypes {

        @Test
        void withUuid() {
            record WithUuid(UUID id, String name) {
            }

            MessageType schema = defaultConfigSchema.createSchema(WithUuid.class);
            String expected = """
                    message WithUuid {
                      optional fixed_len_byte_array(16) id (UUID);
                      optional binary name (STRING);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void withNotNullEnum() {
            record WithNotNullUuid(@NotNull UUID id, String name) {
            }

            MessageType schema = defaultConfigSchema.createSchema(WithNotNullUuid.class);
            String expected = """
                    message WithNotNullUuid {
                      required fixed_len_byte_array(16) id (UUID);
                      optional binary name (STRING);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

    }

    @Nested
    class NestedCollection1Level {

        private final CarpetWriteConfiguration oneLevel = new CarpetWriteConfiguration(AnnotatedLevels.ONE,
                defaultNaming, defaultTimeUnit, null);
        private final JavaRecord2Schema schemaFactory = new JavaRecord2Schema(oneLevel);

        @Test
        void nestedSimpleTypeCollection() {
            record SimpleTypeCollection(String id, List<Integer> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      repeated int32 values;
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedStringCollection() {
            record SimpleTypeCollection(String id, List<String> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      repeated binary values (STRING);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedStringAsEnumCollection() {
            record SimpleTypeCollection(String id, List<@ParquetEnum String> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      repeated binary values (ENUM);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedEnumCollection() {
            record SimpleTypeCollection(String id, List<Category> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      repeated binary values (ENUM);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedJsonCollection() {
            record SimpleTypeCollection(String id, List<@ParquetJson String> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      repeated binary values (JSON);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedBinaryCollection() {
            record SimpleTypeCollection(String id, List<Binary> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      repeated binary values;
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedBsonCollection() {
            record SimpleTypeCollection(String id, List<@ParquetBson Binary> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      repeated binary values (BSON);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedGeometryCollection() {
            record SimpleTypeCollection(String id, List<@ParquetGeometry Binary> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      repeated binary values (GEOMETRY);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedJtsGeometryCollection() {
            record SimpleTypeCollection(String id, List<@ParquetGeometry Geometry> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      repeated binary values (GEOMETRY);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedGeographyCollection() {
            record SimpleTypeCollection(String id, List<@ParquetGeography Binary> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      repeated binary values (GEOGRAPHY);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedJtsGeographyCollection() {
            record SimpleTypeCollection(String id, List<@ParquetGeography Geometry> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      repeated binary values (GEOGRAPHY);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedVariantCollection() {
            record SimpleTypeCollection(String id, List<Variant> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      repeated group values (VARIANT(1)) {
                        required binary metadata;
                        required binary value;
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveNestedCollections() {
            record ConsecutiveNestedCollection(String id, List<List<Integer>> values) {
            }

            assertThrows(RecordTypeConversionException.class,
                    () -> schemaFactory.createSchema(ConsecutiveNestedCollection.class));
        }

        @Test
        void nonConsecutiveNestedCollections() {
            record ChildCollection(String name, List<String> alias) {

            }
            record NonConsecutiveNestedCollection(String id, List<ChildCollection> values) {
            }

            MessageType schema = schemaFactory.createSchema(NonConsecutiveNestedCollection.class);
            String expected = """
                    message NonConsecutiveNestedCollection {
                      optional binary id (STRING);
                      repeated group values {
                        optional binary name (STRING);
                        repeated binary alias (STRING);
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedGenericIsNotSupported() {
            record GenericCollection<T>(String id, List<T> values) {
            }
            assertThrows(RecordTypeConversionException.class,
                    () -> schemaFactory.createSchema(GenericCollection.class));
        }

        @Test
        void nestedMapInCollection() {
            record MapInCollection(String name, List<Map<String, Integer>> ids) {
            }

            MessageType schema = schemaFactory.createSchema(MapInCollection.class);
            String expected = """
                    message MapInCollection {
                      optional binary name (STRING);
                      repeated group ids (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          optional int32 value;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

    }

    @Nested
    class NestedCollection2Level {

        private final CarpetWriteConfiguration twoLevel = new CarpetWriteConfiguration(AnnotatedLevels.TWO,
                defaultNaming, defaultTimeUnit, null);
        private final JavaRecord2Schema schemaFactory = new JavaRecord2Schema(twoLevel);

        @Test
        void nestedSimpleTypeCollection() {
            record SimpleTypeCollection(String id, List<Integer> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated int32 element;
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedRecordCollection() {

            record ChildRecord(String id, Boolean loaded) {

            }
            record NestedRecordCollection(String id, List<ChildRecord> values) {
            }

            MessageType schema = schemaFactory.createSchema(NestedRecordCollection.class);
            String expected = """
                    message NestedRecordCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group element {
                          optional binary id (STRING);
                          optional boolean loaded;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedOneTupleCollection() {

            record OneTuple(String str) {

            }
            record NestedOneTupleCollection(String id, List<OneTuple> my_list) {
            }

            MessageType schema = schemaFactory.createSchema(NestedOneTupleCollection.class);
            String expected = """
                    message NestedOneTupleCollection {
                      optional binary id (STRING);
                      optional group my_list (LIST) {
                        repeated group element {
                          optional binary str (STRING);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedStringCollection() {
            record SimpleTypeCollection(String id, List<String> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated binary element (STRING);
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedStringAsEnumCollection() {
            record SimpleTypeCollection(String id, List<@ParquetEnum String> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated binary element (ENUM);
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedEnumCollection() {
            record SimpleTypeCollection(String id, List<Category> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated binary element (ENUM);
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedJsonCollection() {
            record SimpleTypeCollection(String id, List<@ParquetJson String> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated binary element (JSON);
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedBinaryCollection() {
            record SimpleTypeCollection(String id, List<Binary> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated binary element;
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedBsonCollection() {
            record SimpleTypeCollection(String id, List<@ParquetBson Binary> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated binary element (BSON);
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedGeometryCollection() {
            record SimpleTypeCollection(String id, List<@ParquetGeometry Binary> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated binary element (GEOMETRY);
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedJtsGeometryCollection() {
            record SimpleTypeCollection(String id, List<@ParquetGeometry Geometry> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated binary element (GEOMETRY);
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedGeographyCollection() {
            record SimpleTypeCollection(String id, List<@ParquetGeography Binary> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated binary element (GEOGRAPHY);
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedJtsGeographyCollection() {
            record SimpleTypeCollection(String id, List<@ParquetGeography Geometry> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated binary element (GEOGRAPHY);
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedVariantCollection() {
            record SimpleTypeCollection(String id, List<Variant> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group element (VARIANT(1)) {
                          required binary metadata;
                          required binary value;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveNestedRecordCollection() {

            record ChildRecord(String id, Boolean loaded) {

            }
            record ConsecutiveNestedRecordCollection(String id, List<List<ChildRecord>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveNestedRecordCollection.class);
            String expected = """
                    message ConsecutiveNestedRecordCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group element (LIST) {
                          repeated group element {
                            optional binary id (STRING);
                            optional boolean loaded;
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveTripleNestedRecordCollection() {

            record ChildRecord(String id, Boolean loaded) {

            }
            record ConsecutiveTripleNestedRecordCollection(String id, List<List<List<ChildRecord>>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveTripleNestedRecordCollection.class);
            String expected = """
                    message ConsecutiveTripleNestedRecordCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group element (LIST) {
                          repeated group element (LIST) {
                            repeated group element {
                              optional binary id (STRING);
                              optional boolean loaded;
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveNestedSimpleTypeCollections() {
            record ConsecutiveNestedCollection(String id, List<List<Integer>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveNestedCollection.class);
            String expected = """
                    message ConsecutiveNestedCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group element (LIST) {
                          repeated int32 element;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveTripleNestedSimpleTypeCollections() {
            record ConsecutiveTripleNestedCollection(String id, List<List<List<Integer>>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveTripleNestedCollection.class);
            String expected = """
                    message ConsecutiveTripleNestedCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group element (LIST) {
                          repeated group element (LIST) {
                            repeated int32 element;
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nonConsecutiveNestedCollections() {
            record ChildCollection(String name, List<String> alias) {

            }
            record NonConsecutiveNestedCollection(String id, List<ChildCollection> values) {
            }

            MessageType schema = schemaFactory.createSchema(NonConsecutiveNestedCollection.class);
            String expected = """
                    message NonConsecutiveNestedCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group element {
                          optional binary name (STRING);
                          optional group alias (LIST) {
                            repeated binary element (STRING);
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedGenericIsNotSupported() {
            record GenericCollection<T>(String id, List<T> values) {
            }
            assertThrows(RecordTypeConversionException.class,
                    () -> schemaFactory.createSchema(GenericCollection.class));
        }

        @Test
        void nestedMapInCollection() {
            record MapInCollection(String name, List<Map<String, Integer>> ids) {
            }

            MessageType schema = schemaFactory.createSchema(MapInCollection.class);
            String expected = """
                    message MapInCollection {
                      optional binary name (STRING);
                      optional group ids (LIST) {
                        repeated group element (MAP) {
                          repeated group key_value {
                            required binary key (STRING);
                            optional int32 value;
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

    }

    @Nested
    class NestedCollection3Level {

        private final JavaRecord2Schema schemaFactory = new JavaRecord2Schema(default3Levels);

        @Test
        void nestedIntegerCollection() {
            record SimpleTypeCollection(String id, List<Integer> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional int32 element;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedLongCollection() {
            record SimpleTypeCollection(String id, List<Long> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional int64 element;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedFloatCollection() {
            record SimpleTypeCollection(String id, List<Float> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional float element;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedDoubleCollection() {
            record SimpleTypeCollection(String id, List<Double> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional double element;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedBooleanCollection() {
            record SimpleTypeCollection(String id, List<Boolean> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional boolean element;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedShortCollection() {
            record SimpleTypeCollection(String id, List<Short> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional int32 element (INTEGER(16,true));
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedByteCollection() {
            record SimpleTypeCollection(String id, List<Byte> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional int32 element (INTEGER(8,true));
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedStringCollection() {
            record SimpleTypeCollection(String id, List<String> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional binary element (STRING);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedStringAsEnumCollection() {
            record SimpleTypeCollection(String id, List<@ParquetEnum String> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional binary element (ENUM);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedEnumCollection() {
            record SimpleTypeCollection(String id, List<Category> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional binary element (ENUM);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedJsonCollection() {
            record SimpleTypeCollection(String id, List<@ParquetJson String> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional binary element (JSON);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedBinaryCollection() {
            record SimpleTypeCollection(String id, List<Binary> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional binary element;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedBsonCollection() {
            record SimpleTypeCollection(String id, List<@ParquetBson Binary> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional binary element (BSON);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedGeometryCollection() {
            record SimpleTypeCollection(String id, List<@ParquetGeometry Binary> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional binary element (GEOMETRY);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedJtsGeometryCollection() {
            record SimpleTypeCollection(String id, List<@ParquetGeometry Geometry> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional binary element (GEOMETRY);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedGeographyCollection() {
            record SimpleTypeCollection(String id, List<@ParquetGeography Binary> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional binary element (GEOGRAPHY);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedJtsGeographyCollection() {
            record SimpleTypeCollection(String id, List<@ParquetGeography Geometry> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional binary element (GEOGRAPHY);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedVariantCollection() {
            record SimpleTypeCollection(String id, List<Variant> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional group element (VARIANT(1)) {
                            required binary metadata;
                            required binary value;
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedRecordCollection() {

            record ChildRecord(String id, Boolean loaded) {

            }
            record NestedRecordCollection(String id, List<ChildRecord> values) {
            }

            MessageType schema = schemaFactory.createSchema(NestedRecordCollection.class);
            String expected = """
                    message NestedRecordCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional group element {
                            optional binary id (STRING);
                            optional boolean loaded;
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedNotNullStringCollection() {
            record SimpleTypeCollection(@NotNull String id, @NotNull List<@NotNull String> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeCollection.class);
            String expected = """
                    message SimpleTypeCollection {
                      required binary id (STRING);
                      required group values (LIST) {
                        repeated group list {
                          required binary element (STRING);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveNestedRecordCollection() {

            record ChildRecord(String id, Boolean loaded) {

            }
            record ConsecutiveNestedRecordCollection(String id, List<List<ChildRecord>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveNestedRecordCollection.class);
            String expected = """
                    message ConsecutiveNestedRecordCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional group element (LIST) {
                            repeated group list {
                              optional group element {
                                optional binary id (STRING);
                                optional boolean loaded;
                              }
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveTripleNestedRecordCollection() {

            record ChildRecord(String id, Boolean loaded) {

            }
            record ConsecutiveTripleNestedRecordCollection(String id, List<List<List<ChildRecord>>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveTripleNestedRecordCollection.class);
            String expected = """
                    message ConsecutiveTripleNestedRecordCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional group element (LIST) {
                            repeated group list {
                              optional group element (LIST) {
                                repeated group list {
                                  optional group element {
                                    optional binary id (STRING);
                                    optional boolean loaded;
                                  }
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveTripleNestedNotNullCollection() {

            record ConsecutiveTripleNestedNotNullCollection(@NotNull String id,
                    @NotNull List<@NotNull List<@NotNull List<@NotNull String>>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveTripleNestedNotNullCollection.class);
            String expected = """
                    message ConsecutiveTripleNestedNotNullCollection {
                      required binary id (STRING);
                      required group values (LIST) {
                        repeated group list {
                          required group element (LIST) {
                            repeated group list {
                              required group element (LIST) {
                                repeated group list {
                                  required binary element (STRING);
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveNestedSimpleTypeCollections() {
            record ConsecutiveNestedCollection(String id, List<List<Integer>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveNestedCollection.class);
            String expected = """
                    message ConsecutiveNestedCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional group element (LIST) {
                            repeated group list {
                              optional int32 element;
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveTripleNestedSimpleTypeCollections() {
            record ConsecutiveTripleNestedCollection(String id, List<List<List<Integer>>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveTripleNestedCollection.class);
            String expected = """
                    message ConsecutiveTripleNestedCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional group element (LIST) {
                            repeated group list {
                              optional group element (LIST) {
                                repeated group list {
                                  optional int32 element;
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nonConsecutiveNestedCollections() {
            record ChildCollection(String name, List<String> alias) {

            }
            record NonConsecutiveNestedCollection(String id, List<ChildCollection> values) {
            }

            MessageType schema = schemaFactory.createSchema(NonConsecutiveNestedCollection.class);
            String expected = """
                    message NonConsecutiveNestedCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional group element {
                            optional binary name (STRING);
                            optional group alias (LIST) {
                              repeated group list {
                                optional binary element (STRING);
                              }
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveNestedAnnotatedTypeCollection() {

            record ConsecutiveNestedAnnotatedTypeCollection(String id, List<List<@ParquetJson String>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveNestedAnnotatedTypeCollection.class);
            String expected = """
                    message ConsecutiveNestedAnnotatedTypeCollection {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional group element (LIST) {
                            repeated group list {
                              optional binary element (JSON);
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveTripleNestedAnnotatedTypeCollections() {
            record ConsecutiveTripleNestedAnnotatedTypeCollections(String id,
                    List<List<List<@ParquetBson Binary>>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveTripleNestedAnnotatedTypeCollections.class);
            String expected = """
                    message ConsecutiveTripleNestedAnnotatedTypeCollections {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional group element (LIST) {
                            repeated group list {
                              optional group element (LIST) {
                                repeated group list {
                                  optional binary element (BSON);
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedGenericIsNotSupported() {
            record GenericCollection<T>(String id, List<T> values) {
            }
            assertThrows(RecordTypeConversionException.class,
                    () -> schemaFactory.createSchema(GenericCollection.class));
        }

        @Test
        void collectionWithNestedMap() {
            record CollectionWithNestedMap(String id, List<Map<String, Integer>> values) {
            }

            MessageType schema = schemaFactory.createSchema(CollectionWithNestedMap.class);
            String expected = """
                    message CollectionWithNestedMap {
                      optional binary id (STRING);
                      optional group values (LIST) {
                        repeated group list {
                          optional group element (MAP) {
                            repeated group key_value {
                              required binary key (STRING);
                              optional int32 value;
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedMapInCollection() {
            record MapInCollection(String name, List<Map<String, Integer>> ids) {
            }

            MessageType schema = schemaFactory.createSchema(MapInCollection.class);
            String expected = """
                    message MapInCollection {
                      optional binary name (STRING);
                      optional group ids (LIST) {
                        repeated group list {
                          optional group element (MAP) {
                            repeated group key_value {
                              required binary key (STRING);
                              optional int32 value;
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }
    }

    @Nested
    class NestedMaps {

        private final JavaRecord2Schema schemaFactory = new JavaRecord2Schema(default3Levels);

        @Test
        void nestedSimpleTypeMap() {
            record SimpleTypeMap(String id, Map<String, Integer> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeMap.class);
            String expected = """
                    message SimpleTypeMap {
                      optional binary id (STRING);
                      optional group values (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          optional int32 value;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedNotNullableTypeMap() {
            record SimpleTypeMap(@NotNull String id, @NotNull Map<String, @NotNull Integer> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeMap.class);
            String expected = """
                    message SimpleTypeMap {
                      required binary id (STRING);
                      required group values (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          required int32 value;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedRecordMap() {

            record ChildRecord(String id, Boolean loaded) {

            }
            record NestedRecordMap(String id, Map<String, ChildRecord> values) {
            }

            MessageType schema = schemaFactory.createSchema(NestedRecordMap.class);
            String expected = """
                    message NestedRecordMap {
                      optional binary id (STRING);
                      optional group values (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          optional group value {
                            optional binary id (STRING);
                            optional boolean loaded;
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedVariantTypeMap() {
            record VariantTypeMap(String id, Map<String, Variant> values) {
            }

            MessageType schema = schemaFactory.createSchema(VariantTypeMap.class);
            String expected = """
                    message VariantTypeMap {
                      optional binary id (STRING);
                      optional group values (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          optional group value (VARIANT(1)) {
                            required binary metadata;
                            required binary value;
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void mapWithKeyRecord() {
            record KeyRecord(String id, String category) {

            }
            record SimpleTypeMap(String id, Map<KeyRecord, String> values) {
            }

            MessageType schema = schemaFactory.createSchema(SimpleTypeMap.class);
            String expected = """
                    message SimpleTypeMap {
                      optional binary id (STRING);
                      optional group values (MAP) {
                        repeated group key_value {
                          required group key {
                            optional binary id (STRING);
                            optional binary category (STRING);
                          }
                          optional binary value (STRING);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveNestedRecordMap() {

            record ChildRecord(String id, Boolean loaded) {

            }
            record ConsecutiveNestedRecordMap(String id, Map<String, Map<String, ChildRecord>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveNestedRecordMap.class);
            String expected = """
                    message ConsecutiveNestedRecordMap {
                      optional binary id (STRING);
                      optional group values (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          optional group value (MAP) {
                            repeated group key_value {
                              required binary key (STRING);
                              optional group value {
                                optional binary id (STRING);
                                optional boolean loaded;
                              }
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveNestedMapCollection() {

            record ChildRecord(String id, Boolean loaded) {

            }
            record ConsecutiveNestedRecordMap(String id, Map<String, List<ChildRecord>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveNestedRecordMap.class);
            String expected = """
                    message ConsecutiveNestedRecordMap {
                      optional binary id (STRING);
                      optional group values (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          optional group value (LIST) {
                            repeated group list {
                              optional group element {
                                optional binary id (STRING);
                                optional boolean loaded;
                              }
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveTripleNestedMap() {

            record ChildRecord(String id, Boolean loaded) {

            }
            record ConsecutiveTripleNestedMap(String id,
                    Map<String, Map<String, Map<String, ChildRecord>>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveTripleNestedMap.class);
            String expected = """
                    message ConsecutiveTripleNestedMap {
                      optional binary id (STRING);
                      optional group values (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          optional group value (MAP) {
                            repeated group key_value {
                              required binary key (STRING);
                              optional group value (MAP) {
                                repeated group key_value {
                                  required binary key (STRING);
                                  optional group value {
                                    optional binary id (STRING);
                                    optional boolean loaded;
                                  }
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveTripleNestedNotNullMap() {

            record ConsecutiveTripleNestedNotNullMap(@NotNull String id,
                    @NotNull Map<String, @NotNull Map<String, @NotNull Map<String, @NotNull String>>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveTripleNestedNotNullMap.class);
            String expected = """
                    message ConsecutiveTripleNestedNotNullMap {
                      required binary id (STRING);
                      required group values (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          required group value (MAP) {
                            repeated group key_value {
                              required binary key (STRING);
                              required group value (MAP) {
                                repeated group key_value {
                                  required binary key (STRING);
                                  required binary value (STRING);
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveNestedSimpleTypeMap() {
            record ConsecutiveNestedCollection(String id, Map<String, Map<String, Integer>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveNestedCollection.class);
            String expected = """
                    message ConsecutiveNestedCollection {
                      optional binary id (STRING);
                      optional group values (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          optional group value (MAP) {
                            repeated group key_value {
                              required binary key (STRING);
                              optional int32 value;
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void consecutiveTripleNestedSimpleTypeMap() {
            record ConsecutiveTripleNestedCollection(String id, Map<String, Map<String, Map<String, Integer>>> values) {
            }

            MessageType schema = schemaFactory.createSchema(ConsecutiveTripleNestedCollection.class);
            String expected = """
                    message ConsecutiveTripleNestedCollection {
                      optional binary id (STRING);
                      optional group values (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          optional group value (MAP) {
                            repeated group key_value {
                              required binary key (STRING);
                              optional group value (MAP) {
                                repeated group key_value {
                                  required binary key (STRING);
                                  optional int32 value;
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nonConsecutiveNestedMaps() {
            record ChildCollection(String name, Map<Integer, Long> alias) {

            }
            record NonConsecutiveNestedMaps(String id, Map<String, ChildCollection> values) {
            }

            MessageType schema = schemaFactory.createSchema(NonConsecutiveNestedMaps.class);
            String expected = """
                    message NonConsecutiveNestedMaps {
                      optional binary id (STRING);
                      optional group values (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          optional group value {
                            optional binary name (STRING);
                            optional group alias (MAP) {
                              repeated group key_value {
                                required int32 key;
                                optional int64 value;
                              }
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void genericKeyMapNotSupported() {
            record GenericMap<T>(String id, Map<T, String> values) {
            }
            assertThrows(RecordTypeConversionException.class,
                    () -> schemaFactory.createSchema(GenericMap.class));
        }

        @Test
        void genericValueMapNotSupported() {
            record GenericMap<T>(String id, Map<String, T> values) {
            }
            assertThrows(RecordTypeConversionException.class,
                    () -> schemaFactory.createSchema(GenericMap.class));
        }

    }

    @Nested
    class ColumnNameConversion {

        @Test
        void fieldAliasRecordTest() {
            record FieldAliasRecord(long id, @Alias("nombre") String name) {
            }

            MessageType schema = defaultConfigSchema.createSchema(FieldAliasRecord.class);
            String expected = """
                    message FieldAliasRecord {
                      required int64 id;
                      optional binary nombre (STRING);
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Nested
        class ToSnakeCase {

            private final CarpetWriteConfiguration snakeCase = new CarpetWriteConfiguration(AnnotatedLevels.THREE,
                    ColumnNamingStrategy.SNAKE_CASE, defaultTimeUnit, null);
            private final JavaRecord2Schema java2Schema = new JavaRecord2Schema(snakeCase);

            @Test
            void fromCamelCase() {
                record SomeClass(long someId, int operationName, int with3) {
                }

                MessageType schema = java2Schema.createSchema(SomeClass.class);
                String expected = """
                        message SomeClass {
                          required int64 some_id;
                          required int32 operation_name;
                          required int32 with3;
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

            @Test
            void alreadySnakeCase() {
                record SomeClass(long some_id, int operation_name, int with3) {
                }

                MessageType schema = java2Schema.createSchema(SomeClass.class);
                String expected = """
                        message SomeClass {
                          required int64 some_id;
                          required int32 operation_name;
                          required int32 with3;
                        }
                        """;
                assertEquals(expected, schema.toString());
            }

        }
    }

    @Nested
    class FieldIdMapping {

        @Test
        void simpleRecordWithFieldIds() {
            record SimpleRecord(
                    @FieldId(1) String uuid,
                    @FieldId(2) int statusCode,
                    @FieldId(3) long durationMillis,
                    @FieldId(4) String error) {
            }

            MessageType schema = defaultConfigSchema.createSchema(SimpleRecord.class);
            String expected = """
                    message SimpleRecord {
                      optional binary uuid (STRING) = 1;
                      required int32 statusCode = 2;
                      required int64 durationMillis = 3;
                      optional binary error (STRING) = 4;
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void mixedRecordWithAndWithoutFieldIds() {
            record MixedRecord(
                    @FieldId(10) String id,
                    String name,
                    @FieldId(20) int value) {
            }

            MessageType schema = defaultConfigSchema.createSchema(MixedRecord.class);
            String expected = """
                    message MixedRecord {
                      optional binary id (STRING) = 10;
                      optional binary name (STRING);
                      required int32 value = 20;
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void collectionWithFieldIds() {
            record CollectionRecord(@FieldId(1) String id, @FieldId(2) List<Integer> values) {
            }

            MessageType schema = defaultConfigSchema.createSchema(CollectionRecord.class);
            String expected = """
                    message CollectionRecord {
                      optional binary id (STRING) = 1;
                      optional group values (LIST) = 2 {
                        repeated group list {
                          optional int32 element;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void mapWithFieldIds() {
            record MapRecord(@FieldId(1) String id, @FieldId(2) Map<String, Integer> scores) {
            }

            MessageType schema = defaultConfigSchema.createSchema(MapRecord.class);
            String expected = """
                    message MapRecord {
                      optional binary id (STRING) = 1;
                      optional group scores (MAP) = 2 {
                        repeated group key_value {
                          required binary key (STRING);
                          optional int32 value;
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedRecordWithFieldIds() {
            record ChildRecord(@FieldId(100) String key, @FieldId(101) int value) {
            }
            record ParentRecord(@FieldId(1) long id, @FieldId(2) String name, @FieldId(3) ChildRecord child) {
            }

            MessageType schema = defaultConfigSchema.createSchema(ParentRecord.class);
            String expected = """
                    message ParentRecord {
                      required int64 id = 1;
                      optional binary name (STRING) = 2;
                      optional group child = 3 {
                        optional binary key (STRING) = 100;
                        required int32 value = 101;
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void complexNestedStructureWithFieldIds() {
            record ChildRecord1(
                    @FieldId(11) String attribute,
                    @FieldId(12) long value) {
            }

            record ChildRecord2(
                    @FieldId(21) String attribute,
                    @FieldId(22) long value) {
            }

            record ChildRecord3(
                    @FieldId(31) String attribute,
                    @FieldId(32) long value) {
            }

            record ParentRecord(
                    @FieldId(1) String id,
                    @FieldId(2) int status,
                    @FieldId(3) long durationMillis,
                    @FieldId(4) String error,
                    @FieldId(5) ChildRecord1 foo,
                    @FieldId(6) List<ChildRecord2> bar,
                    @FieldId(7) Map<String, ChildRecord3> baz) {
            }

            MessageType schema = defaultConfigSchema.createSchema(ParentRecord.class);
            String expected = """
                    message ParentRecord {
                      optional binary id (STRING) = 1;
                      required int32 status = 2;
                      required int64 durationMillis = 3;
                      optional binary error (STRING) = 4;
                      optional group foo = 5 {
                        optional binary attribute (STRING) = 11;
                        required int64 value = 12;
                      }
                      optional group bar (LIST) = 6 {
                        repeated group list {
                          optional group element {
                            optional binary attribute (STRING) = 21;
                            required int64 value = 22;
                          }
                        }
                      }
                      optional group baz (MAP) = 7 {
                        repeated group key_value {
                          required binary key (STRING);
                          optional group value {
                            optional binary attribute (STRING) = 31;
                            required int64 value = 32;
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedRecordsInListElementsShouldHaveFieldIds() {
            record Item(@FieldId(100) String name, @FieldId(101) int quantity) {
            }
            record TestRecord(@FieldId(1) List<Item> items) {
            }

            MessageType schema = defaultConfigSchema.createSchema(TestRecord.class);
            String expected = """
                    message TestRecord {
                      optional group items (LIST) = 1 {
                        repeated group list {
                          optional group element {
                            optional binary name (STRING) = 100;
                            required int32 quantity = 101;
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedRecordsInMapValuesShouldHaveFieldIds() {
            record Item(@FieldId(200) String description, @FieldId(201) double price) {
            }
            record TestRecord(@FieldId(1) Map<String, Item> products) {
            }

            MessageType schema = defaultConfigSchema.createSchema(TestRecord.class);
            String expected = """
                    message TestRecord {
                      optional group products (MAP) = 1 {
                        repeated group key_value {
                          required binary key (STRING);
                          optional group value {
                            optional binary description (STRING) = 200;
                            required double price = 201;
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void nestedCollectionsShouldHandleFieldIdsCorrectly() {
            record TestRecord(
                    @FieldId(1) List<List<String>> nestedLists,
                    @FieldId(2) Map<String, List<Integer>> mapWithLists) {
            }

            MessageType schema = defaultConfigSchema.createSchema(TestRecord.class);
            String expected = """
                    message TestRecord {
                      optional group nestedLists (LIST) = 1 {
                        repeated group list {
                          optional group element (LIST) {
                            repeated group list {
                              optional binary element (STRING);
                            }
                          }
                        }
                      }
                      optional group mapWithLists (MAP) = 2 {
                        repeated group key_value {
                          required binary key (STRING);
                          optional group value (LIST) {
                            repeated group list {
                              optional int32 element;
                            }
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void sameFieldIdsInDifferentRecordScopesShouldBeAllowed() {
            record ChildRecord(@FieldId(1) String attr) {
            }
            record ParentRecord(
                    @FieldId(1) String id,
                    @FieldId(2) ChildRecord child1,
                    @FieldId(3) Map<String, ChildRecord> child2) {
            }

            MessageType schema = defaultConfigSchema.createSchema(ParentRecord.class);
            String expected = """
                    message ParentRecord {
                      optional binary id (STRING) = 1;
                      optional group child1 = 2 {
                        optional binary attr (STRING) = 1;
                      }
                      optional group child2 (MAP) = 3 {
                        repeated group key_value {
                          required binary key (STRING);
                          optional group value {
                            optional binary attr (STRING) = 1;
                          }
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void setWithFieldIdsShouldWorkLikeList() {
            record TestRecord(@FieldId(1) Set<String> tags) {
            }

            MessageType schema = defaultConfigSchema.createSchema(TestRecord.class);
            String expected = """
                    message TestRecord {
                      optional group tags (LIST) = 1 {
                        repeated group list {
                          optional binary element (STRING);
                        }
                      }
                    }
                    """;
            assertEquals(expected, schema.toString());
        }

        @Test
        void duplicateFieldIdsInSameRecordShouldThrowException() {
            record DuplicateIdRecord(
                    @FieldId(1) String field1,
                    @FieldId(1) String field2) {
            }

            var exception = assertThrows(RecordTypeConversionException.class, () -> {
                defaultConfigSchema.createSchema(DuplicateIdRecord.class);
            });

            assertTrue(exception.getMessage().contains("Duplicate field ID 1"));
            assertTrue(exception.getMessage().contains("DuplicateIdRecord"));
            assertTrue(exception.getMessage().contains("must be unique within the same record scope"));
        }

        @Test
        void duplicateFieldIdsInNestedRecordShouldThrowException() {
            record NestedDuplicateIdRecord(
                    @FieldId(10) String attr1,
                    @FieldId(10) int attr2) {
            }

            record ParentRecord(
                    @FieldId(1) String id,
                    @FieldId(2) NestedDuplicateIdRecord nested) {
            }

            var exception = assertThrows(RecordTypeConversionException.class, () -> {
                defaultConfigSchema.createSchema(ParentRecord.class);
            });

            assertTrue(exception.getMessage().contains("Duplicate field ID 10"));
            assertTrue(exception.getMessage().contains("NestedDuplicateIdRecord"));
            assertTrue(exception.getMessage().contains("must be unique within the same record scope"));
        }

        @Test
        void multipleDuplicateFieldIdsShouldReportFirst() {
            record MultipleDuplicates(
                    @FieldId(1) String field1,
                    @FieldId(2) String field2,
                    @FieldId(1) String field3,
                    @FieldId(2) String field4) {
            }

            var exception = assertThrows(RecordTypeConversionException.class, () -> {
                defaultConfigSchema.createSchema(MultipleDuplicates.class);
            });

            // Should report the first duplicate encountered (field ID 1)
            assertTrue(exception.getMessage().contains("Duplicate field ID 1"));
        }
    }

}
