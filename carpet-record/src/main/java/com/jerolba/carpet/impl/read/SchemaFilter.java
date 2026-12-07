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

import static com.jerolba.carpet.impl.Parameterized.getParameterizedCollection;
import static com.jerolba.carpet.impl.Parameterized.getParameterizedMap;
import static com.jerolba.carpet.impl.read.ReadReflection.collectionFactory;
import static com.jerolba.carpet.impl.read.ReadReflection.mapFactory;
import static com.jerolba.carpet.impl.read.SchemaValidation.hasMapShape;
import static com.jerolba.carpet.impl.read.SchemaValidation.isBasicSupportedType;
import static com.jerolba.carpet.impl.read.SchemaValidation.isThreeLevel;
import static org.apache.parquet.schema.LogicalTypeAnnotation.listType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.mapType;

import java.lang.reflect.RecordComponent;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.VariantLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Type.Repetition;

import com.jerolba.carpet.RecordTypeConversionException;
import com.jerolba.carpet.impl.JavaType;
import com.jerolba.carpet.impl.ParameterizedCollection;
import com.jerolba.carpet.impl.ParameterizedMap;
import com.jerolba.carpet.impl.read.ColumnToFieldMapper.NameMap;

class SchemaFilter {

    private final SchemaValidation validation;
    private final ColumnToFieldMapper columnToFieldMapper;

    public SchemaFilter(SchemaValidation validation, ColumnToFieldMapper columnToFieldMapper) {
        this.validation = validation;
        this.columnToFieldMapper = columnToFieldMapper;
    }

    public MessageType project(Class<?> readClass, GroupType schema) {
        if (Map.class.isAssignableFrom(readClass)) {
            return new MessageType(schema.getName(), schema.getFields());
        }
        ColumnPath path = new ColumnPath();
        GroupType projected = filter(readClass, path, schema);
        return new MessageType(projected.getName(), projected.getFields());
    }

    private GroupType filter(Class<?> readClass, ColumnPath path, GroupType schema) {
        if (!readClass.isRecord()) {
            throw new RecordTypeConversionException(readClass.getName() + " is not a Java Record");
        }

        Map<String, NameMap> mapFields = columnToFieldMapper.mapFields(schema, readClass.getRecordComponents());

        Map<String, Type> inProjection = new HashMap<>();
        for (RecordComponent recordComponent : readClass.getRecordComponents()) {
            NameMap nameMap = mapFields.get(recordComponent.getName());
            if (nameMap == null) {
                validation.validateMissingColumn(readClass, recordComponent.getName());
                continue;
            }
            Type parquetType = nameMap.parquetType();
            String parquetFieldName = parquetType.getName();
            ColumnPath column = path.add(readClass, recordComponent.getName(), parquetFieldName);
            if (parquetType.isRepetition(Repetition.REPEATED)) {
                Type type = analyzeOneLevelStructure(column, recordComponent, parquetType, parquetFieldName);
                inProjection.put(parquetFieldName, type);
                continue;
            }

            if (parquetType.isPrimitive()) {
                PrimitiveType primitiveType = parquetType.asPrimitiveType();
                JavaType javaType = new JavaType(recordComponent.getType(), recordComponent.getDeclaredAnnotations());
                validation.validatePrimitiveCompatibility(primitiveType, javaType);
                validation.validateNullability(primitiveType, recordComponent);
                inProjection.put(parquetFieldName, parquetType);
                continue;
            }
            GroupType asGroupType = parquetType.asGroupType();
            LogicalTypeAnnotation typeAnnotation = parquetType.getLogicalTypeAnnotation();
            if (typeAnnotation == listType()) {
                if (!Collection.class.isAssignableFrom(recordComponent.getType())) {
                    throw new RecordTypeConversionException("Field '" + parquetFieldName + "' is not a collection in '"
                            + column.getClassName() + "' mapping column '" + column.path() + "'");
                }
                validation.validateNullability(parquetType, recordComponent);
                var parameterized = getParameterizedCollection(recordComponent);
                Type type = analyzeMultipleLevelStructure(column, parquetFieldName, parameterized, asGroupType);
                inProjection.put(parquetFieldName, type);
                continue;
            }
            if (typeAnnotation == mapType()) {
                if (!Map.class.isAssignableFrom(recordComponent.getType())) {
                    throw new RecordTypeConversionException("Field '" + parquetFieldName + "' is not a map in '"
                            + column.getClassName() + "' mapping column '" + column.path() + "'");
                }
                validation.validateNullability(parquetType, recordComponent);
                var parameterized = getParameterizedMap(recordComponent);
                Type type = analizeMapStructure(column, parquetFieldName, parameterized, asGroupType);
                inProjection.put(parquetFieldName, type);
                continue;
            }
            if (asGroupType.getLogicalTypeAnnotation() instanceof VariantLogicalTypeAnnotation &&
                    new JavaType(recordComponent.getType()).isVariant()) {
                validation.validateNullability(parquetType, recordComponent);
                inProjection.put(parquetFieldName, parquetType);
                continue;
            }

            if (recordComponent.getType().isRecord()) {
                validation.validateNullability(parquetType, recordComponent);

                GroupType recordSchema = filter(recordComponent.getType(), column, asGroupType);
                inProjection.put(parquetFieldName, recordSchema);
                continue;
            }
            if (Map.class.isAssignableFrom(recordComponent.getType())) {
                var parameterized = getParameterizedMap(recordComponent);
                if (parameterized.getGenericKey().getActualJavaType().isString()) {
                    Class<?> valueType = parameterized.getGenericValue().getActualType();
                    if (valueType.equals(Object.class)) {
                        validation.validateNullability(parquetType, recordComponent);
                        inProjection.put(parquetFieldName, parquetType);
                        continue;
                    } else {
                        throw new RecordTypeConversionException(
                                "To map record to Map, values must be Object: Map<String, Object>");
                    }
                } else {
                    throw new RecordTypeConversionException(
                            "To map record to Map, keys must be String: Map<String, Object>");
                }
            }
            throw new RecordTypeConversionException("Column '" + column.path() + "' of '" + column.getClassName()
                    + "' is a group, but field '" + recordComponent.getName() + "' is "
                    + recordComponent.getType().getName() + " instead of a record, collection, map or Variant");
        }
        List<Type> projection = schema.getFields().stream()
                .filter(f -> inProjection.containsKey(f.getName()))
                .map(f -> inProjection.get(f.getName()))
                .toList();
        return new GroupType(schema.getRepetition(), schema.getName(), projection);
    }

    private Type analyzeOneLevelStructure(ColumnPath column, RecordComponent recordComponent,
            Type parquetType, String fieldName) {

        // Java field must be a collection type
        if (!Collection.class.isAssignableFrom(recordComponent.getType())) {
            throw new RecordTypeConversionException("Repeated field " + recordComponent.getName() + " of "
                    + column.getClassName() + " is not a collection");
        }
        var generic = getParameterizedCollection(recordComponent);
        validateCollectionIsInstantiable(column, fieldName, generic.getCollectionType());
        if (generic.isCollection()) {
            // Is Java child recursive collection or map?
            throw new RecordTypeConversionException(
                    "1-level collections can no embed nested collections (List<List<?>>)");
        }
        if (generic.isMap()) {
            return analizeMapStructure(column, parquetType.getName(), generic.getAsMap(), parquetType.asGroupType());
        }
        if (parquetType.isPrimitive()) {
            // if collection type is Java "primitive"
            var primitiveType = parquetType.asPrimitiveType();
            validation.validatePrimitiveCompatibility(primitiveType, generic.getActualJavaType());
            return parquetType;
        }
        var asGroupType = parquetType.asGroupType();
        if (generic.getActualJavaType().isVariant()
                && asGroupType.getLogicalTypeAnnotation() instanceof VariantLogicalTypeAnnotation) {
            return parquetType;
        }
        // if collection type is Java "Record"
        var actualCollectionType = generic.getActualType();
        if (actualCollectionType.isRecord()) {
            return filter(actualCollectionType, column, asGroupType);
        }
        throw new RecordTypeConversionException("Field " + fieldName + " of type " + actualCollectionType.getName()
                + " is not a basic type or a Java record");
    }

    private Type analyzeMultipleLevelStructure(ColumnPath column, String name, ParameterizedCollection parameterized,
            GroupType groupType) {
        validateCollectionIsInstantiable(column, name, parameterized.getCollectionType());
        if (groupType.getFieldCount() > 1) {
            throw new RecordTypeConversionException("Nested list " + groupType.getName() + " must have only one item");
        }
        Type groupChild = groupType.getFields().get(0);
        if (!groupChild.isRepetition(Repetition.REPEATED)) {
            throw new RecordTypeConversionException(
                    "Nested list element " + groupChild.getName() + " must be REPEATED");
        }
        if (isThreeLevel(groupChild)) {
            GroupType listGroup = groupChild.asGroupType();
            Type childGroupChild = listGroup.getFields().get(0);
            return analyzeListLevelStructure(column, name, parameterized, groupType, listGroup, childGroupChild);
        }
        return analyzeListLevelStructure(column, name, parameterized, groupType, null, groupChild);
    }

    private Type analyzeListLevelStructure(ColumnPath column, String name, ParameterizedCollection generic,
            GroupType parentGroupType, GroupType listGroup, Type childElement) {

        if (listGroup != null) {
            // In 2-level lists the element is the repeated field, and it can not be null
            validation.validateNullability(childElement, generic.getActualJavaType(),
                    column.path() + "." + childElement.getName(), column.getClassName());
        }
        if (generic.isCollection() || generic.isMap()) {
            Type listOrMap = analizeListOrMap(column, childElement, generic, name, "Element of list field");
            Type filtered = rewrapListIfExists(listGroup, listOrMap);
            return parentGroupType.withNewFields(filtered);
        }
        if (childElement.isPrimitive()) {
            var primitiveType = childElement.asPrimitiveType();
            validation.validatePrimitiveCompatibility(primitiveType, generic.getActualJavaType());
            return parentGroupType;
        }
        JavaType actualJavaType = generic.getActualJavaType();
        if (actualJavaType.isVariant()
                && childElement.getLogicalTypeAnnotation() instanceof VariantLogicalTypeAnnotation) {
            Type listGroupMapped = rewrapListIfExists(listGroup, childElement.asGroupType());
            return parentGroupType.withNewFields(listGroupMapped);
        }
        var actualCollectionType = generic.getActualType();
        if (actualCollectionType.isRecord()) {
            GroupType childMapped = filter(actualCollectionType, column, childElement.asGroupType());
            Type listGroupMapped = rewrapListIfExists(listGroup, childMapped);
            return parentGroupType.withNewFields(listGroupMapped);
        }
        if (isBasicSupportedType(actualJavaType) && !childElement.isPrimitive()) {
            throw new RecordTypeConversionException(
                    childElement.getName() + " is not compatible with " + actualCollectionType.getName());
        }
        throw new RecordTypeConversionException("Field " + name + " of type "
                + actualCollectionType.getName() + " is not a basic type or " + "a Java record");
    }

    private Type rewrapListIfExists(GroupType listGroupRepeated, Type type) {
        if (listGroupRepeated == null) {
            return type;
        }
        return listGroupRepeated.withNewFields(type);
    }

    private Type analizeMapStructure(ColumnPath column, String name, ParameterizedMap parameterized,
            GroupType mapType) {
        validateMapIsInstantiable(column, name, parameterized.getMapType());
        if (!hasMapShape(mapType)) {
            throw new RecordTypeConversionException("Field " + mapType.getName() + " is not a valid map");
        }
        GroupType keyValueType = mapType.getFields().get(0).asGroupType();

        // Review Key
        ParameterizedCollection genericKey = parameterized.getGenericKey();
        if (genericKey.isCollection() || genericKey.isMap()) {
            throw new RecordTypeConversionException("Maps and Collections can not be key of a Map");
        }
        Type key = analyzeSimpleMapElement(genericKey, keyValueType.getFields().get(0), column);

        // Review value
        Type value = keyValueType.getFields().get(1);
        ParameterizedCollection genericValue = parameterized.getGenericValue();
        validation.validateNullability(value, genericValue.getActualJavaType(),
                column.path() + "." + value.getName(), column.getClassName());
        if (genericValue.isCollection() || genericValue.isMap()) {
            value = analizeListOrMap(column, value, genericValue, name, "Value of map field");
        } else if (value.getLogicalTypeAnnotation() instanceof VariantLogicalTypeAnnotation) {
            if (!genericValue.getActualJavaType().isVariant()) {
                throw new RecordTypeConversionException("Field " + name + " of " + column.getClassName()
                        + " is not a variant type");
            }
        } else {
            value = analyzeSimpleMapElement(genericValue, value, column);
        }
        Type keyValueRebuild = keyValueType.withNewFields(key, value);
        return mapType.withNewFields(keyValueRebuild);
    }

    private static String describeValue(Type value) {
        if (value.isPrimitive()) {
            return "a primitive value (" + value.asPrimitiveType().getPrimitiveTypeName() + ")";
        }
        return "a group value that is neither a list nor a map";
    }

    private Type analyzeSimpleMapElement(ParameterizedCollection generic, Type elementType, ColumnPath column) {
        if (elementType.isPrimitive()) {
            validation.validatePrimitiveCompatibility(elementType.asPrimitiveType(), generic.getActualJavaType());
            return elementType;
        } else if (generic.getActualType().isRecord()) {
            return filter(generic.getActualType(), column, elementType.asGroupType());
        }
        throw new RecordTypeConversionException(generic.getActualType().getName() + " is not a valid type for a Map");
    }

    private Type analizeListOrMap(ColumnPath column, Type value, ParameterizedCollection genericValue, String name,
            String owner) {
        LogicalTypeAnnotation typeAnnotation = value.getLogicalTypeAnnotation();
        if (typeAnnotation == listType()) {
            if (!genericValue.isCollection()) {
                throw new RecordTypeConversionException("Field " + name + " of " + column.getClassName()
                        + " is not a collection");
            }
            return analyzeMultipleLevelStructure(column, name, genericValue.getAsCollection(),
                    value.asGroupType());
        }
        if (typeAnnotation == mapType()) {
            if (!genericValue.isMap()) {
                throw new RecordTypeConversionException("Field " + name + " of " + column.getClassName()
                        + " is not a map");
            }
            return analizeMapStructure(column, name, genericValue.getAsMap(), value.asGroupType());
        }
        String expected = genericValue.isCollection() ? "a collection" : "a map";
        throw new RecordTypeConversionException(owner + " " + name + " of " + column.getClassName()
                + " is declared as " + expected + ", but column '" + column.path() + "' has "
                + describeValue(value));
    }

    /**
     * Checks when the schema is validated that the Java collection type can be
     * created, instead of failing later when the converters are built.
     */
    private static void validateCollectionIsInstantiable(ColumnPath column, String name, Class<?> collectionType) {
        try {
            collectionFactory(collectionType);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Field " + name + " of " + column.getClassName() + ": "
                    + e.getMessage(), e);
        }
    }

    private static void validateMapIsInstantiable(ColumnPath column, String name, Class<?> mapType) {
        try {
            mapFactory(mapType);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Field " + name + " of " + column.getClassName() + ": "
                    + e.getMessage(), e);
        }
    }
}
