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
package com.jerolba.carpet.model;

import static com.jerolba.carpet.model.FieldTypes.INTEGER;
import static com.jerolba.carpet.model.FieldTypes.STRING;
import static com.jerolba.carpet.model.FieldTypes.canonicalConstructor;
import static com.jerolba.carpet.model.FieldTypes.readRecordModel;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import com.jerolba.carpet.RecordTypeConversionException;

class ReadRecordModelTypeTest {

    record Pair(String name, Integer value) {
    }

    static class PairBean {

        private String name;
        private Integer value;

        public void setName(String name) {
            this.name = name;
        }

        public void setValue(Integer value) {
            this.value = value;
        }

    }

    @Nested
    class ValueObjectFieldIds {

        @Test
        void duplicateFieldIdIsRejected() {
            var model = readRecordModel(Pair.class)
                    .valueObjectType(canonicalConstructor(Pair.class))
                    .withField("name", STRING.fieldId(1));

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> model.withField("value", INTEGER.fieldId(1)));
            assertTrue(exception.getMessage().contains("Duplicate field ID 1"));
        }

        @Test
        void distinctAndMissingFieldIdsAreAccepted() {
            assertDoesNotThrow(() -> readRecordModel(Pair.class)
                    .valueObjectType(canonicalConstructor(Pair.class))
                    .withField("name", STRING.fieldId(1))
                    .withField("value", INTEGER.fieldId(2)));
            assertDoesNotThrow(() -> readRecordModel(Pair.class)
                    .valueObjectType(canonicalConstructor(Pair.class))
                    .withField("name", STRING)
                    .withField("value", INTEGER));
        }

        @Test
        void sameFieldIdInNestedRecordIsAccepted() {
            record Parent(Pair pair, String other) {
            }
            var child = readRecordModel(Pair.class)
                    .valueObjectType(canonicalConstructor(Pair.class))
                    .withField("name", STRING.fieldId(1))
                    .withField("value", INTEGER.fieldId(2));

            assertDoesNotThrow(() -> readRecordModel(Parent.class)
                    .valueObjectType(canonicalConstructor(Parent.class))
                    .withField("pair", child.fieldId(1))
                    .withField("other", STRING.fieldId(2)));
        }
    }

    @Nested
    class BeanFieldIds {

        @Test
        void duplicateFieldIdIsRejected() {
            var model = readRecordModel(PairBean.class)
                    .beanType(PairBean::new)
                    .withField("name", STRING.fieldId(1), PairBean::setName);

            var exception = assertThrows(RecordTypeConversionException.class,
                    () -> model.withField("value", INTEGER.fieldId(1), PairBean::setValue));
            assertTrue(exception.getMessage().contains("Duplicate field ID 1"));
        }

        @Test
        void distinctFieldIdsAreAccepted() {
            assertDoesNotThrow(() -> readRecordModel(PairBean.class)
                    .beanType(PairBean::new)
                    .withField("name", STRING.fieldId(1), PairBean::setName)
                    .withField("value", INTEGER.fieldId(2), PairBean::setValue));
        }
    }

    record Canonical(int value) {
    }

    // The reader recognizes the canonical constructor of a model by identity
    @Test
    void canonicalConstructorIsTheSameFunctionForEachRecordClass() {
        assertSame(canonicalConstructor(Canonical.class), canonicalConstructor(Canonical.class));
    }

}
