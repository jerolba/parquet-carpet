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

import static com.jerolba.carpet.FieldMatchingStrategy.FIELD_NAME;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.parquet.io.api.GroupConverter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.junit.jupiter.api.Test;

import com.jerolba.carpet.RecordTypeConversionException;

class MainGroupConverterTest {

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

    private final MessageType schema = new MessageType("foo",
            new PrimitiveType(REQUIRED, PrimitiveTypeName.INT32, "age"));
    private final ColumnToFieldMapper fieldMapper = new ColumnToFieldMapper(FIELD_NAME);

    private GroupConverter converterFor(Class<?> recordClass, Object[] result) {
        return new MainGroupConverter(fieldMapper).newCarpetGroupConverter(schema, recordClass,
                record -> result[0] = record);
    }

    private void readAge(GroupConverter root, int age) {
        root.start();
        root.getConverter(0).asPrimitiveConverter().addInt(age);
        root.end();
    }

    @Test
    void validRecordIsCreated() {
        Object[] result = new Object[1];
        readAge(converterFor(PositiveAge.class, result), 10);
        assertEquals(new PositiveAge(10), result[0]);
    }

    @Test
    void constructorFailureKeepsTheOriginalCause() {
        GroupConverter root = converterFor(PositiveAge.class, new Object[1]);

        var exception = assertThrows(IllegalStateException.class, () -> readAge(root, -1));
        assertEquals("Error creating an instance of " + PositiveAge.class.getName()
                + ": java.lang.IllegalArgumentException: age must be positive", exception.getMessage());
        var cause = assertInstanceOf(IllegalArgumentException.class, exception.getCause());
        assertEquals("age must be positive", cause.getMessage());
    }

    @Test
    void readingContinuesAfterConstructorFailure() {
        Object[] result = new Object[1];
        GroupConverter root = converterFor(PositiveAge.class, result);

        assertThrows(IllegalStateException.class, () -> readAge(root, -1));
        readAge(root, 5);
        assertEquals(new PositiveAge(5), result[0]);
    }

    @Test
    void errorsAreNotWrapped() {
        GroupConverter root = converterFor(FailsWithError.class, new Object[1]);

        var error = assertThrows(StackOverflowError.class, () -> readAge(root, 1));
        assertTrue(error.getMessage().contains("simulated"));
    }

    @Test
    void unknownFieldInGroupFieldsMapperIsAConversionException() {
        var mapper = new GroupFieldsMapper(schema, PositiveAge.class, fieldMapper);

        assertEquals(0, mapper.getIndex("age"));
        assertEquals("age", mapper.getRecordComponent("age").getName());

        var noIndex = assertThrows(RecordTypeConversionException.class, () -> mapper.getIndex("missing"));
        assertTrue(noIndex.getMessage().startsWith("Field missing not present in class"), noIndex.getMessage());
        var noComponent = assertThrows(RecordTypeConversionException.class,
                () -> mapper.getRecordComponent("missing"));
        assertTrue(noComponent.getMessage().startsWith("Field missing not present in class"),
                noComponent.getMessage());
    }

}
