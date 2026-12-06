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

import java.util.Collection;
import java.util.List;

public record ListType(boolean isNotNull, Integer fieldId, FieldType type, Class<?> implementation)
        implements FieldType, CollectionType {

    public ListType {
        if (type == null) {
            throw new IllegalArgumentException("List type can not be null");
        }
        CollectionImplementationValidator.requireListImplementation(implementation);
    }

    public ListType notNull() {
        return new ListType(true, fieldId, type, implementation);
    }

    public ListType fieldId(Integer fieldId) {
        return new ListType(isNotNull, fieldId, type, implementation);
    }

    /**
     * Sets the concrete {@link List} class used to instantiate the collection
     * when reading. It must be a public, concrete class with a public no-arg
     * constructor.
     */
    public <T extends List<?>> ListType implementedBy(Class<T> implementation) {
        return new ListType(isNotNull, fieldId, type, implementation);
    }

    @Override
    public Class<Collection> getClassType() {
        return Collection.class;
    }

}