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

import static java.util.Objects.requireNonNull;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import com.jerolba.carpet.RecordTypeConversionException;

public final class BeanReadRecordModelType<T> implements ReadRecordModelType<T> {

    private final Class<T> recordClass;
    private final Supplier<T> classFactory;
    private final List<BeanReadField<T>> fields = new ArrayList<>();
    private final Map<String, BeanReadField<T>> indexedFields = new HashMap<>();
    private boolean isNotNull = false;
    private Integer fieldId;
    private final Set<Integer> usedFieldIds = new HashSet<>();

    public static <T> BeanReadRecordModelType<T> readModel(Class<T> entityClass, Supplier<T> beanFactory) {
        requireNonNull(entityClass, "entityClass");
        requireNonNull(beanFactory, "beanFactory");
        return new BeanReadRecordModelType<>(entityClass, beanFactory);
    }

    public record BeanReadField<T>(String parquetFieldName, FieldType fieldType, BiConsumer<T, ?> setter)
            implements ReadField {
    }

    BeanReadRecordModelType(Class<T> entityClass, Supplier<T> classFactory) {
        this.recordClass = entityClass;
        this.classFactory = classFactory;
    }

    @Override
    public Class<?> getClassType() {
        return recordClass;
    }

    public BeanReadRecordModelType<T> notNull() {
        isNotNull = true;
        return this;
    }

    public BeanReadRecordModelType<T> fieldId(Integer fieldId) {
        this.fieldId = fieldId;
        return this;
    }

    @Override
    public boolean isNotNull() {
        return isNotNull;
    }

    @Override
    public Integer fieldId() {
        return fieldId;
    }

    public Supplier<T> getClassFactory() {
        return classFactory;
    }

    @Override
    public List<BeanReadField<T>> getFields() {
        return fields;
    }

    /**
     * Adds a field filled through a bean setter.
     *
     * The setter is a {@link BiConsumer}, so the value is passed boxed for every
     * field and row, even when the {@link FieldType} is {@code notNull()}.
     *
     * @param parquetFieldName the parquet field name
     * @param type             the read model of the field
     * @param setter           the method that assigns the value to the bean
     * @param <R>              the type accepted by the setter
     * @return this model
     */
    public <R> BeanReadRecordModelType<T> withField(String parquetFieldName, FieldType type, BiConsumer<T, R> setter) {
        requireNonNull(parquetFieldName);
        requireNonNull(type);
        requireNonNull(setter);
        if (indexedFields.containsKey(parquetFieldName)) {
            throw new IllegalArgumentException(parquetFieldName + " already defined");
        }
        validateNestedReadRecordType(type);
        addUsedFieldId(type);
        var field = new BeanReadField<>(parquetFieldName, type, setter);
        fields.add(field);
        indexedFields.put(parquetFieldName, field);
        return this;
    }

    private void addUsedFieldId(FieldType fieldType) {
        Integer id = fieldType.fieldId();
        if (id == null) {
            return;
        }
        if (!usedFieldIds.add(id)) {
            throw new RecordTypeConversionException(
                    "Duplicate field ID " + id + " found in record " + recordClass.getSimpleName() +
                            ". Field IDs must be unique within the same record scope.");
        }
    }

    private void validateNestedReadRecordType(FieldType type) {
        if (type instanceof WriteRecordModelType) {
            throw new IllegalArgumentException("Can not declare a WriteRecordType as a field of ReadRecordType");
        }
        if (type instanceof CollectionType coll) {
            validateNestedReadRecordType(coll.type());
        } else if (type instanceof MapType map) {
            validateNestedReadRecordType(map.keyType());
            validateNestedReadRecordType(map.valueType());
        }
    }
}
