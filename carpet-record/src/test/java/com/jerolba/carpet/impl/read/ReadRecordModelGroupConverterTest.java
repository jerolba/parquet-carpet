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

import static com.jerolba.carpet.model.FieldTypes.INTEGER;
import static com.jerolba.carpet.model.FieldTypes.LIST;
import static com.jerolba.carpet.model.FieldTypes.MAP;
import static com.jerolba.carpet.model.FieldTypes.STRING;
import static com.jerolba.carpet.model.FieldTypes.VARIANT;
import static com.jerolba.carpet.model.FieldTypes.canonicalConstructor;
import static com.jerolba.carpet.model.FieldTypes.readRecordModel;
import static org.apache.parquet.schema.MessageTypeParser.parseMessageType;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.apache.parquet.schema.Types.buildGroup;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.parquet.io.api.GroupConverter;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import com.jerolba.carpet.RecordTypeConversionException;
import com.jerolba.carpet.model.FieldType;
import com.jerolba.carpet.model.ReadRecordModelType;

/**
 * The schema filter rejects the schemas used here before any converter is
 * created when reading. The converters are built directly to check that they
 * fail with a conversion exception, and not with a generic one, if they are
 * ever reached with a schema that does not match the model.
 */
class ReadRecordModelGroupConverterTest {

    static class Target {

        public Target(Object... args) {
        }

        void setValue(Object value) {
        }

    }

    private final Type child = new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "id");
    private final GroupType groupColumn = buildGroup(OPTIONAL).addField(child).named("value");
    private final GroupType schema = new MessageType("foo", groupColumn);

    @Nested
    class GroupColumnMappedToSimpleType {

        @Test
        void valueObjectModel() {
            var model = readRecordModel(Target.class).valueObjectType(Target::new)
                    .withField("value", STRING);

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> ReadRecordModelGroupConverter.createGroupConverter(schema, model, value -> {
                    }));
            assertTrue(exception.getMessage().contains("'value'"), exception.getMessage());
            assertTrue(exception.getMessage().contains(String.class.getName()), exception.getMessage());
        }

        @Test
        void beanModel() {
            var model = readRecordModel(Target.class).beanType(Target::new)
                    .withField("value", STRING, Target::setValue);

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> ReadRecordModelGroupConverter.createGroupConverter(schema, model, value -> {
                    }));
            assertTrue(exception.getMessage().contains(String.class.getName()), exception.getMessage());
        }

    }

    @Nested
    class InstanceCreationFailure {

        record PositiveAge(int age) {
            PositiveAge {
                if (age < 0) {
                    throw new IllegalArgumentException("age must be positive");
                }
            }
        }

        record FailsWithError(int age) {
            FailsWithError {
                throw new StackOverflowError("simulated");
            }
        }

        static class AgeBean {

            private int age;

            void setAge(Integer age) {
                this.age = age;
            }

        }

        private final MessageType ageSchema = new MessageType("foo",
                new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age"));

        private GroupConverter valueObjectConverter(Class<? extends Record> recordClass, Object[] result) {
            @SuppressWarnings({ "unchecked", "rawtypes" })
            var model = readRecordModel((Class) recordClass)
                    .valueObjectType(canonicalConstructor(recordClass))
                    .withField("age", INTEGER.notNull());
            return ReadRecordModelGroupConverter.createGroupConverter(ageSchema, model,
                    record -> result[0] = record);
        }

        private void readAge(GroupConverter root, int age) {
            root.start();
            root.getConverter(0).asPrimitiveConverter().addInt(age);
            root.end();
        }

        @Test
        void constructorFailureKeepsTheOriginalCause() {
            GroupConverter root = valueObjectConverter(PositiveAge.class, new Object[1]);

            var exception = assertThrows(IllegalStateException.class, () -> readAge(root, -1));
            assertEquals("Error creating an instance of " + PositiveAge.class.getName()
                    + ": java.lang.IllegalArgumentException: age must be positive", exception.getMessage());
            var cause = assertInstanceOf(IllegalArgumentException.class, exception.getCause());
            assertEquals("age must be positive", cause.getMessage());
        }

        @Test
        void readingContinuesAfterConstructorFailure() {
            Object[] result = new Object[1];
            GroupConverter root = valueObjectConverter(PositiveAge.class, result);

            assertThrows(IllegalStateException.class, () -> readAge(root, -1));
            readAge(root, 5);
            assertEquals(new PositiveAge(5), result[0]);
        }

        @Test
        void constructorErrorsAreNotWrapped() {
            GroupConverter root = valueObjectConverter(FailsWithError.class, new Object[1]);

            var error = assertThrows(StackOverflowError.class, () -> readAge(root, 1));
            assertTrue(error.getMessage().contains("simulated"));
        }

        @Test
        void beanFactoryFailureKeepsTheOriginalCause() {
            var model = readRecordModel(AgeBean.class)
                    .beanType(() -> {
                        throw new IllegalArgumentException("no bean");
                    })
                    .withField("age", INTEGER.notNull(), AgeBean::setAge);
            GroupConverter root = ReadRecordModelGroupConverter.createGroupConverter(ageSchema, model, value -> {
            });

            var exception = assertThrows(IllegalStateException.class, () -> readAge(root, 1));
            assertEquals("Error creating an instance of " + AgeBean.class.getName()
                    + ": java.lang.IllegalArgumentException: no bean", exception.getMessage());
            assertInstanceOf(IllegalArgumentException.class, exception.getCause());
        }

    }

    /**
     * A converter is chosen only when both the parquet logical type and the model
     * type agree, so a mismatch fails instead of building a converter for the
     * wrong structure.
     */
    @Nested
    class LogicalTypeAndModelMismatch {

        private final ReadRecordModelType<Target> record = readRecordModel(Target.class)
                .valueObjectType(Target::new)
                .withField("id", INTEGER);

        private RecordTypeConversionException createConverter(String schema, FieldType valueType) {
            var model = readRecordModel(Target.class).valueObjectType(Target::new)
                    .withField("value", valueType);
            return assertThrows(RecordTypeConversionException.class,
                    () -> ReadRecordModelGroupConverter.createGroupConverter(parseMessageType(schema), model,
                            value -> {
                            }));
        }

        @Test
        void listColumnReadAsRecord() {
            var exception = createConverter("""
                    message foo {
                      optional group value (LIST) {
                        repeated group list {
                          optional int32 id;
                        }
                      }
                    }""", record);
            assertEquals("Parquet list 'value' can not be read as " + Target.class.getName(),
                    exception.getMessage());
        }

        @Test
        void mapColumnReadAsList() {
            var exception = createConverter("""
                    message foo {
                      optional group value (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          optional int32 value;
                        }
                      }
                    }""", LIST.ofType(INTEGER));
            assertTrue(exception.getMessage().startsWith("Parquet map 'value' can not be read as"),
                    exception.getMessage());
        }

        @Test
        void groupColumnReadAsVariant() {
            var exception = createConverter("""
                    message foo {
                      optional group value {
                        required int32 id;
                      }
                    }""", VARIANT);
            assertTrue(exception.getMessage().startsWith("Parquet group 'value' can not be read as"),
                    exception.getMessage());
        }

        @Test
        void primitiveColumnReadAsRecord() {
            var exception = createConverter("""
                    message foo {
                      optional int32 value;
                    }""", record);
            assertEquals("Parquet primitive INT32 'value' can not be read as " + Target.class.getName(),
                    exception.getMessage());
        }

        @Test
        void primitiveMapValueReadAsList() {
            var exception = createConverter("""
                    message foo {
                      optional group value (MAP) {
                        repeated group key_value {
                          required binary key (STRING);
                          optional int32 value;
                        }
                      }
                    }""", MAP.ofTypes(STRING, LIST.ofType(INTEGER)));
            assertTrue(exception.getMessage().startsWith("Parquet primitive INT32 'value' can not be read as"),
                    exception.getMessage());
        }

        @Test
        void listElementReadAsMap() {
            var exception = createConverter("""
                    message foo {
                      optional group value (LIST) {
                        repeated group list {
                          optional group element (LIST) {
                            repeated group list {
                              optional int32 element;
                            }
                          }
                        }
                      }
                    }""", LIST.ofType(MAP.ofTypes(STRING, INTEGER)));
            assertTrue(exception.getMessage().startsWith("Parquet list 'element' can not be read as"),
                    exception.getMessage());
        }

        @Test
        void collectionAsMapKey() {
            var exception = createConverter("""
                    message foo {
                      optional group value (MAP) {
                        repeated group key_value {
                          required group key (LIST) {
                            repeated group list {
                              optional int32 element;
                            }
                          }
                          optional int32 value;
                        }
                      }
                    }""", MAP.ofTypes(LIST.ofType(INTEGER), INTEGER));
            assertTrue(exception.getMessage().endsWith("is not a valid key for a Map"), exception.getMessage());
        }

        @Test
        void oneLevelMapElementWithoutMapShape() {
            var exception = createConverter("""
                    message foo {
                      repeated group value {
                        required int32 id;
                      }
                    }""", LIST.ofType(MAP.ofTypes(STRING, INTEGER)));
            assertTrue(exception.getMessage().startsWith("Parquet group 'value' can not be read as"),
                    exception.getMessage());
        }

        @Test
        void beanModelUsesTheSameChecks() {
            var model = readRecordModel(Target.class).beanType(Target::new)
                    .withField("value", record, Target::setValue);
            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> ReadRecordModelGroupConverter.createGroupConverter(parseMessageType("""
                            message foo {
                              optional int32 value;
                            }"""), model, value -> {
                            }));
            assertEquals("Parquet primitive INT32 'value' can not be read as " + Target.class.getName(),
                    exception.getMessage());
        }

    }

}
