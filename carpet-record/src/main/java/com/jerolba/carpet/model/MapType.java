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

import java.util.Map;

public record MapType(boolean isNotNull, Integer fieldId, FieldType keyType, FieldType valueType,
        Class<?> implementation)
        implements FieldType {

    public MapType {
        if (keyType == null) {
            throw new IllegalArgumentException("Map key type can not be null");
        }
        if (valueType == null) {
            throw new IllegalArgumentException("Map value type can not be null");
        }
        CollectionImplementationValidator.requireMapImplementation(implementation);
    }

    public MapType notNull() {
        return new MapType(true, fieldId, keyType, valueType, implementation);
    }

    public MapType fieldId(Integer fieldId) {
        return new MapType(isNotNull, fieldId, keyType, valueType, implementation);
    }

    /**
     * Sets the concrete {@link Map} class used to instantiate the map when
     * reading. It must be a public, concrete class with a public no-arg
     * constructor.
     */
    public <T extends Map<?, ?>> MapType implementedBy(Class<T> implementation) {
        return new MapType(isNotNull, fieldId, keyType, valueType, implementation);
    }

    @Override
    public Class<Map> getClassType() {
        return Map.class;
    }

}