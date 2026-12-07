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
package com.jerolba.carpet.impl;

import static com.jerolba.carpet.impl.NotNullField.isNotNull;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.RecordComponent;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.jerolba.carpet.annotation.NotNull;

class NotNullFieldTest {

    record Components(
            int primitive,
            String plain,
            @NotNull String carpetNotNull,
            @NullabilityAnnotations.NotNull String componentOnly,
            @NullabilityAnnotations.NonNull String typeUseOnly,
            @NullabilityAnnotations.NonNull List<String> typeUseCollection,
            List<@NullabilityAnnotations.NonNull String> typeUseInElement,
            Map<String, @NullabilityAnnotations.NonNull Integer> typeUseInValue) {
    }

    private RecordComponent component(String name) {
        for (RecordComponent component : Components.class.getRecordComponents()) {
            if (component.getName().equals(name)) {
                return component;
            }
        }
        throw new IllegalArgumentException(name);
    }

    @Test
    void primitiveIsNotNull() {
        assertTrue(isNotNull(component("primitive")));
    }

    @Test
    void notAnnotatedIsNullable() {
        assertFalse(isNotNull(component("plain")));
    }

    @Test
    void annotationDeclaredOnTheRecordComponent() {
        assertTrue(isNotNull(component("componentOnly")));
    }

    @Test
    void annotationThatTargetsTheComponentAndTheType() {
        assertTrue(isNotNull(component("carpetNotNull")));
    }

    @Test
    void annotationDeclaredOnlyOnTheType() {
        assertTrue(isNotNull(component("typeUseOnly")));
        assertTrue(isNotNull(component("typeUseCollection")));
    }

    @Test
    void annotationOnTypeArgumentsDoesNotMakeTheComponentNotNull() {
        assertFalse(isNotNull(component("typeUseInElement")));
        assertFalse(isNotNull(component("typeUseInValue")));
    }

}
