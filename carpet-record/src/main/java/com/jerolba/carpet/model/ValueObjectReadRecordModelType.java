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
import java.util.function.Function;

import com.jerolba.carpet.RecordTypeConversionException;

public final class ValueObjectReadRecordModelType<T> implements ReadRecordModelType<T> {

    private final Class<T> recordClass;
    private final Function<Object[], T> constructor;
    private final List<FieldNameType> fields = new ArrayList<>();
    private final Map<String, FieldNameType> indexedFields = new HashMap<>();
    private boolean isNotNull = false;
    private Integer fieldId;
    private final Set<Integer> usedFieldIds = new HashSet<>();

    public record FieldNameType(String parquetFieldName, FieldType fieldType) implements ReadField {
    }

    public static <T> ValueObjectReadRecordModelType<T> readModel(Class<T> entityClass,
            Function<Object[], T> constructor) {
        requireNonNull(entityClass, "entityClass");
        requireNonNull(constructor, "constructor");
        return new ValueObjectReadRecordModelType<>(entityClass, constructor);
    }

    private ValueObjectReadRecordModelType(Class<T> entityClass, Function<Object[], T> constructor) {
        this.recordClass = entityClass;
        this.constructor = constructor;
    }

    @Override
    public Class<?> getClassType() {
        return recordClass;
    }

    public ValueObjectReadRecordModelType<T> notNull() {
        isNotNull = true;
        return this;
    }

    public ValueObjectReadRecordModelType<T> fieldId(Integer fieldId) {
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

    public Function<Object[], T> getConstructor() {
        return constructor;
    }

    @Override
    public List<FieldNameType> getFields() {
        return fields;
    }

    /**
     * Adds a field whose value is passed to the constructor function, in the order
     * the fields are added.
     *
     * When the value is absent, the field receives {@code null}, or the default
     * value of its type if the class is not a record and {@code type} is declared
     * with {@code notNull()}. See
     * {@link ReadRecordModelTypeBuilder#valueObjectType(java.util.function.Function)}
     * for the details.
     *
     * @param fieldName the parquet field name
     * @param type      the read model of the field
     * @return this model
     */
    public ValueObjectReadRecordModelType<T> withField(String fieldName, FieldType type) {
        requireNonNull(fieldName);
        requireNonNull(type);
        if (indexedFields.containsKey(fieldName)) {
            throw new IllegalArgumentException(fieldName + " already defined");
        }
        validateNestedReadRecordType(type);
        addUsedFieldId(type);
        var field = new FieldNameType(fieldName, type);
        fields.add(field);
        indexedFields.put(fieldName, field);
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
            throw new IllegalArgumentException(
                    "Can not declare a WriteRecordModelType as a field of ReadRecordModelType");
        }
        if (type instanceof CollectionType coll) {
            validateNestedReadRecordType(coll.type());
        } else if (type instanceof MapType map) {
            validateNestedReadRecordType(map.keyType());
            validateNestedReadRecordType(map.valueType());
        }
    }

}
