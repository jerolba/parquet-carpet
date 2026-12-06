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

import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.locationtech.jts.geom.Geometry;

import com.jerolba.carpet.RecordTypeConversionException;
import com.jerolba.carpet.model.CollectionType;
import com.jerolba.carpet.model.FieldType;
import com.jerolba.carpet.model.GeometryType;
import com.jerolba.carpet.model.ListType;
import com.jerolba.carpet.model.MapType;
import com.jerolba.carpet.model.ReadField;
import com.jerolba.carpet.model.ReadRecordModelType;
import com.jerolba.carpet.model.SetType;
import com.jerolba.carpet.model.ValueObjectReadRecordModelType;

/**
 * Validates that a read model matches the structure of the class it creates.
 * The model declares the order and the types of the values passed to the
 * constructor, while the class declares the real constructor parameters. Any
 * disagreement would otherwise surface as a {@link ClassCastException} or as an
 * {@link IllegalArgumentException} from the constructor, without a useful
 * message, when the first row is read.
 */
final class ReadRecordModelValidation {

    private ReadRecordModelValidation() {
    }

    static void validate(ReadRecordModelType<?> model) {
        if (model instanceof ValueObjectReadRecordModelType<?> valueObjectModel) {
            validateRecordComponents(valueObjectModel);
        }
        for (ReadField field : model.getFields()) {
            validateFieldType(field.fieldType());
        }
    }

    private static void validateRecordComponents(ValueObjectReadRecordModelType<?> model) {
        Class<?> targetClass = model.getClassType();
        if (targetClass == null || !targetClass.isRecord()) {
            return;
        }
        RecordComponent[] components = targetClass.getRecordComponents();
        List<? extends ReadField> fields = model.getFields();
        if (fields.size() != components.length) {
            throw new RecordTypeConversionException("Read model for " + targetClass.getName()
                    + " defines " + fields.size() + " fields but the record has "
                    + components.length + " components");
        }
        for (int i = 0; i < components.length; i++) {
            validateComponent(targetClass, components[i], fields.get(i));
        }
    }

    private static void validateComponent(Class<?> targetClass, RecordComponent component, ReadField field) {
        Class<?> componentType = component.getType();
        Class<?> expectedType = componentType.isPrimitive() ? boxed(componentType) : componentType;
        if (!isCompatible(expectedType, field.fieldType())) {
            throw new RecordTypeConversionException("Read model field '" + field.parquetFieldName()
                    + "' of " + targetClass.getName() + " creates " + createdType(field.fieldType()).getName()
                    + " but the record component '" + component.getName() + "' is "
                    + componentType.getName());
        }
        if (componentType.isPrimitive() && !field.fieldType().isNotNull()) {
            throw new RecordTypeConversionException("Read model field '" + field.parquetFieldName()
                    + "' of " + targetClass.getName() + " maps to primitive component '"
                    + component.getName() + "'. Declare it with notNull()");
        }
    }

    private static void validateFieldType(FieldType fieldType) {
        if (fieldType instanceof ReadRecordModelType<?> nestedRecord) {
            validate(nestedRecord);
        } else if (fieldType instanceof CollectionType collectionType) {
            validateFieldType(collectionType.type());
        } else if (fieldType instanceof MapType mapType) {
            validateFieldType(mapType.keyType());
            validateFieldType(mapType.valueType());
        }
    }

    private static boolean isCompatible(Class<?> expectedType, FieldType fieldType) {
        if (expectedType.isAssignableFrom(createdType(fieldType))) {
            return true;
        }
        // The geometry converter builds the concrete JTS type from the stored WKB,
        // so a GEOMETRY field can feed a record component of any Geometry subtype.
        return fieldType instanceof GeometryType && Geometry.class.isAssignableFrom(expectedType);
    }

    /**
     * Returns the class of the instances the reader creates for a field type. For
     * collections and maps it is the configured implementation, resolving the
     * interfaces to the defaults that {@link ReadReflection} instantiates.
     */
    private static Class<?> createdType(FieldType fieldType) {
        if (fieldType instanceof ListType listType) {
            return listType.implementation().equals(List.class) ? ArrayList.class : listType.implementation();
        }
        if (fieldType instanceof SetType setType) {
            return setType.implementation().equals(Set.class) ? HashSet.class : setType.implementation();
        }
        if (fieldType instanceof MapType mapType) {
            return mapType.implementation().equals(Map.class) ? HashMap.class : mapType.implementation();
        }
        return fieldType.getClassType();
    }

    private static Class<?> boxed(Class<?> primitiveType) {
        return switch (primitiveType.getName()) {
        case "byte" -> Byte.class;
        case "short" -> Short.class;
        case "int" -> Integer.class;
        case "long" -> Long.class;
        case "float" -> Float.class;
        case "double" -> Double.class;
        case "boolean" -> Boolean.class;
        case "char" -> Character.class;
        default -> primitiveType;
        };
    }

}
