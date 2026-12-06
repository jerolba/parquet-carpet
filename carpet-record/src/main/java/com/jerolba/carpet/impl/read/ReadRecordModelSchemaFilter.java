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

import static com.jerolba.carpet.impl.read.SchemaValidation.hasMapShape;
import static com.jerolba.carpet.impl.read.SchemaValidation.isBasicSupportedType;
import static com.jerolba.carpet.impl.read.SchemaValidation.isThreeLevel;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.toMap;
import static org.apache.parquet.schema.LogicalTypeAnnotation.listType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.mapType;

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
import com.jerolba.carpet.model.CollectionType;
import com.jerolba.carpet.model.FieldType;
import com.jerolba.carpet.model.MapType;
import com.jerolba.carpet.model.ReadField;
import com.jerolba.carpet.model.ReadRecordModelType;
import com.jerolba.carpet.model.VariantType;

class ReadRecordModelSchemaFilter {

    private final SchemaValidation validation;

    public ReadRecordModelSchemaFilter(SchemaValidation validation) {
        this.validation = validation;
    }

    public MessageType project(ReadRecordModelType<?> readRecord, GroupType schema) {
        ColumnPath path = new ColumnPath();
        GroupType projected = filter(readRecord, path, schema);
        return new MessageType(projected.getName(), projected.getFields());
    }

    private GroupType filter(ReadRecordModelType<?> readRecord, ColumnPath path, GroupType schema) {
        Map<String, Type> parquetIndexed = schema.getFields().stream().collect(toMap(Type::getName, identity()));
        Class<?> readClass = readRecord.getClassType();
        Map<String, Type> inProjection = new HashMap<>();
        for (ReadField readField : readRecord.getFields()) {
            FieldType fieldType = readField.fieldType();
            Type parquetType = parquetIndexed.get(readField.parquetFieldName());
            if (parquetType == null) {
                validation.validateMissingColumn(readClass, readField.parquetFieldName());
                continue;
            }
            String parquetFieldName = parquetType.getName();
            ColumnPath column = path.add(readClass, readField.parquetFieldName(), parquetFieldName);
            if (parquetType.isRepetition(Repetition.REPEATED)) {
                Type type = analyzeOneLevelStructure(column, readField, parquetType, parquetFieldName);
                inProjection.put(parquetFieldName, type);
                continue;
            }

            if (parquetType.isPrimitive()) {
                PrimitiveType primitiveType = parquetType.asPrimitiveType();
                JavaType javaType = new JavaType(fieldType.getClassType());
                validation.validatePrimitiveCompatibility(primitiveType, javaType);
                validation.validateNullability(primitiveType, fieldType, readClass);
                inProjection.put(parquetFieldName, parquetType);
                continue;
            }
            GroupType asGroupType = parquetType.asGroupType();
            LogicalTypeAnnotation typeAnnotation = parquetType.getLogicalTypeAnnotation();
            if (typeAnnotation == listType()) {
                if (!(fieldType instanceof CollectionType collectionType)) {
                    throw new RecordTypeConversionException("Field '" + parquetFieldName + "' is not a collection in '"
                            + column.getClassName() + "' mapping column '" + column.path() + "'");
                }
                validation.validateNullability(parquetType, fieldType, readClass);
                Type type = analyzeMultipleLevelStructure(column, readField.parquetFieldName(), collectionType,
                        asGroupType);
                inProjection.put(parquetFieldName, type);
                continue;
            }
            if (typeAnnotation == mapType()) {
                if (!(fieldType instanceof MapType mapType)) {
                    throw new RecordTypeConversionException("Field '" + parquetFieldName + "' is not a map in '"
                            + column.getClassName() + "' mapping column '" + column.path() + "'");
                }
                validation.validateNullability(parquetType, fieldType, readClass);
                Type type = analizeMapStructure(column, parquetFieldName, mapType, asGroupType);
                inProjection.put(parquetFieldName, type);
                continue;
            }
            if (typeAnnotation instanceof VariantLogicalTypeAnnotation && fieldType instanceof VariantType) {
                validation.validateNullability(parquetType, fieldType, readClass);
                inProjection.put(parquetFieldName, parquetType);
                continue;
            }

            if (fieldType instanceof ReadRecordModelType<?> innerRecord) {
                validation.validateNullability(parquetType, fieldType, readClass);

                GroupType recordSchema = filter(innerRecord, column, asGroupType);
                inProjection.put(parquetFieldName, recordSchema);
                continue;
            }
            throw new RecordTypeConversionException("Column '" + column.path() + "' of '" + column.getClassName()
                    + "' is a group, but the read model maps it to " + fieldType.getClassType().getName()
                    + " instead of a record, list, map or variant");
        }
        List<Type> projection = schema.getFields().stream()
                .filter(f -> inProjection.containsKey(f.getName()))
                .map(f -> inProjection.get(f.getName()))
                .toList();
        return new GroupType(schema.getRepetition(), schema.getName(), projection);
    }

    private Type analyzeOneLevelStructure(ColumnPath column, ReadField columnInfo,
            Type parquetType, String fieldName) {

        FieldType fieldType = columnInfo.fieldType();
        // Java field must be a collection type
        if (!(fieldType instanceof CollectionType collectionType)) {
            throw new RecordTypeConversionException("Repeated field " + columnInfo.parquetFieldName() + " of "
                    + column.getClassName() + " is not a collection");
        }
        var listElementsType = collectionType.type();
        if (listElementsType instanceof CollectionType) {
            // Is Java child recursive collection or map?
            throw new RecordTypeConversionException(
                    "1-level collections can not embed nested collections (List<List<?>>)");
        }
        // if collection type is a Map
        if (listElementsType instanceof MapType mapType) {
            return analizeMapStructure(column, parquetType.getName(), mapType, parquetType.asGroupType());
        }
        // if collection type is a Variant
        if (parquetType.getLogicalTypeAnnotation() instanceof VariantLogicalTypeAnnotation
                && listElementsType instanceof VariantType) {
            return parquetType;
        }
        // if collection type is Java "primitive"
        if (parquetType.isPrimitive()) {
            var primitiveType = parquetType.asPrimitiveType();
            validation.validatePrimitiveCompatibility(primitiveType, new JavaType(listElementsType.getClassType()));
            return parquetType;
        }
        // if collection type is Java "Record"
        if (listElementsType instanceof ReadRecordModelType<?> recordType) {
            return filter(recordType, column, parquetType.asGroupType());
        }
        throw new RecordTypeConversionException("Field " + fieldName + " of type " + listElementsType.getClassType()
                + " is not correctly mapped");
    }

    private Type analyzeMultipleLevelStructure(ColumnPath column, String name, CollectionType collectionType,
            GroupType groupType) {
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
            return analyzeListLevelStructure(column, name, collectionType, groupType, listGroup, childGroupChild);
        }
        return analyzeListLevelStructure(column, name, collectionType, groupType, null, groupChild);
    }

    private Type analyzeListLevelStructure(ColumnPath column, String name, CollectionType collectionType,
            GroupType parentGroupType, GroupType listGroup, Type childElement) {
        FieldType innerCollectionType = collectionType.type();
        if (listGroup != null) {
            // In a 2-level list the element is the repeated field, which can not be null
            validateNullability(column, childElement, innerCollectionType);
        }
        if (innerCollectionType instanceof CollectionType || innerCollectionType instanceof MapType) {
            Type listOrMap = analizeListOrMap(column, childElement, innerCollectionType, name,
                    "Element of list field");
            Type filtered = rewrapListIfExists(listGroup, listOrMap);
            return parentGroupType.withNewFields(filtered);
        }
        if (childElement.isPrimitive()) {
            PrimitiveType primitiveType = childElement.asPrimitiveType();
            validation.validatePrimitiveCompatibility(primitiveType, new JavaType(innerCollectionType.getClassType()));
            return parentGroupType;
        }
        if (childElement.getLogicalTypeAnnotation() instanceof VariantLogicalTypeAnnotation
                && innerCollectionType instanceof VariantType) {
            Type listGroupMapped = rewrapListIfExists(listGroup, childElement.asGroupType());
            return parentGroupType.withNewFields(listGroupMapped);
        }
        if (innerCollectionType instanceof ReadRecordModelType<?> recordType) {
            GroupType childMapped = filter(recordType, column, childElement.asGroupType());
            Type listGroupMapped = rewrapListIfExists(listGroup, childMapped);
            return parentGroupType.withNewFields(listGroupMapped);
        }
        if (isBasicSupportedType(new JavaType(innerCollectionType.getClassType())) && !childElement.isPrimitive()) {
            throw new RecordTypeConversionException(
                    childElement.getName() + " is not compatible with " + innerCollectionType.getClassType().getName());
        }
        throw new RecordTypeConversionException("Field " + name + " of type "
                + innerCollectionType.getClassType().getName() + " is not a basic type or " + "a Java record");
    }

    /**
     * Validates the nullability of a list element or a map key or value, naming it
     * after the column that contains it.
     */
    private void validateNullability(ColumnPath column, Type parquetElement, FieldType elementType) {
        validation.validateNullability(parquetElement, elementType,
                column.path() + "." + parquetElement.getName(), column.getClassName());
    }

    private Type rewrapListIfExists(GroupType listGroupRepeated, Type type) {
        if (listGroupRepeated == null) {
            return type;
        }
        return listGroupRepeated.withNewFields(type);
    }

    private Type analizeMapStructure(ColumnPath column, String name, MapType modelMapType,
            GroupType parquetMapType) {
        if (!hasMapShape(parquetMapType)) {
            throw new RecordTypeConversionException("Field " + parquetMapType.getName() + " is not a valid map");
        }
        GroupType keyValueType = parquetMapType.getFields().get(0).asGroupType();

        // Review Key
        Type key = keyValueType.getFields().get(0);
        FieldType keyActualType = modelMapType.keyType();
        if (keyActualType instanceof CollectionType || keyActualType instanceof MapType) {
            throw new RecordTypeConversionException("Maps and Collections can not be key of a Map");
        }
        if (key.isPrimitive()) {
            PrimitiveType primitiveType = key.asPrimitiveType();
            validation.validatePrimitiveCompatibility(primitiveType, new JavaType(keyActualType.getClassType()));
        } else if (keyActualType instanceof ReadRecordModelType<?> recorType) {
            key = filter(recorType, column, key.asGroupType());
        } else {
            throw new RecordTypeConversionException(keyActualType.getClassType().getName()
                    + " is not a valid key for a Map");
        }

        // Review value
        FieldType valueActualType = modelMapType.valueType();
        Type value = keyValueType.getFields().get(1);
        validateNullability(column, value, valueActualType);
        if (valueActualType instanceof CollectionType || valueActualType instanceof MapType) {
            value = analizeListOrMap(column, value, valueActualType, name, "Value of map field");
        } else if (valueActualType instanceof VariantType) {
            if (!(value.getLogicalTypeAnnotation() instanceof VariantLogicalTypeAnnotation)) {
                throw new RecordTypeConversionException("Field " + name + " of " + column.getClassName()
                        + " is not a variant type in the parquet schema");
            }
        } else if (value.isPrimitive()) {
            validation.validatePrimitiveCompatibility(value.asPrimitiveType(),
                    new JavaType(valueActualType.getClassType()));
        } else if (valueActualType instanceof ReadRecordModelType<?> readRecordModelType) {
            value = filter(readRecordModelType, column, value.asGroupType());
        } else {
            throw new RecordTypeConversionException(
                    valueActualType.getClassType().getName() + " is not a valid type for a Map value");
        }
        Type keyValueRebuild = keyValueType.withNewFields(key, value);
        return parquetMapType.withNewFields(keyValueRebuild);
    }

    /**
     * Analyzes a list element or a map value that the model declares as a
     * collection or a map, failing when the column holds something else.
     *
     * @param owner describes what {@code value} is in the error message ("Element
     *              of list field", "Value of map field")
     */
    private Type analizeListOrMap(ColumnPath column, Type value, FieldType declaredType, String name,
            String owner) {
        LogicalTypeAnnotation typeAnnotation = value.getLogicalTypeAnnotation();
        if (typeAnnotation == listType()) {
            if (!(declaredType instanceof CollectionType collectionType)) {
                throw new RecordTypeConversionException("Field " + name + " of " + column.getClassName()
                        + " is not a collection");
            }
            return analyzeMultipleLevelStructure(column, name, collectionType, value.asGroupType());
        }
        if (typeAnnotation == mapType()) {
            if (!(declaredType instanceof MapType mapType)) {
                throw new RecordTypeConversionException("Field " + name + " of " + column.getClassName()
                        + " is not a map");
            }
            return analizeMapStructure(column, name, mapType, value.asGroupType());
        }
        String expected = declaredType instanceof CollectionType ? "a collection" : "a map";
        throw new RecordTypeConversionException(owner + " " + name + " of " + column.getClassName()
                + " is declared as " + expected + ", but column '" + column.path() + "' has "
                + describeValue(value));
    }

    private static String describeValue(Type value) {
        if (value.isPrimitive()) {
            return "a primitive value (" + value.asPrimitiveType().getPrimitiveTypeName() + ")";
        }
        return "a group value that is neither a list nor a map";
    }

}