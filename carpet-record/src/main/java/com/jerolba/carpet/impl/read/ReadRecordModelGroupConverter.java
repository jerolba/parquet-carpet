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

import static com.jerolba.carpet.impl.read.PrimitiveConverterFactory.buildPrimitiveConverter;
import static com.jerolba.carpet.impl.read.ReadReflection.collectionFactory;
import static com.jerolba.carpet.impl.read.ReadReflection.mapFactory;
import static com.jerolba.carpet.impl.read.SchemaValidation.hasMapShape;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.toMap;
import static org.apache.parquet.schema.LogicalTypeAnnotation.listType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.mapType;

import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.apache.parquet.io.api.Converter;
import org.apache.parquet.io.api.GroupConverter;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.VariantLogicalTypeAnnotation;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Type.Repetition;

import com.jerolba.carpet.RecordTypeConversionException;
import com.jerolba.carpet.model.BeanReadRecordModelType;
import com.jerolba.carpet.model.BeanReadRecordModelType.BeanReadField;
import com.jerolba.carpet.model.BooleanType;
import com.jerolba.carpet.model.ByteType;
import com.jerolba.carpet.model.CollectionType;
import com.jerolba.carpet.model.DoubleType;
import com.jerolba.carpet.model.FieldType;
import com.jerolba.carpet.model.FieldTypes;
import com.jerolba.carpet.model.FloatType;
import com.jerolba.carpet.model.IntegerType;
import com.jerolba.carpet.model.LongType;
import com.jerolba.carpet.model.MapType;
import com.jerolba.carpet.model.ReadRecordModelType;
import com.jerolba.carpet.model.ShortType;
import com.jerolba.carpet.model.ValueObjectReadRecordModelType;
import com.jerolba.carpet.model.ValueObjectReadRecordModelType.FieldNameType;
import com.jerolba.carpet.model.VariantType;

class ReadRecordModelGroupConverter {

    public static GroupConverter createGroupConverter(GroupType schema, ReadRecordModelType<?> readModel,
            Consumer<Object> groupConsumer) {
        if (readModel instanceof ValueObjectReadRecordModelType<?> asValueObject) {
            return new ConstructorGroupConverter(schema, asValueObject, groupConsumer);
        }
        if (readModel instanceof BeanReadRecordModelType<?> asValueObject) {
            return new SetterGroupConverter(schema, asValueObject, groupConsumer);
        }

        throw new RecordTypeConversionException(
                "Unsupported read model type " + readModel.getClass().getName());
    }

    private static class ConstructorGroupConverter extends GroupConverter {

        private final Consumer<Object> groupConsumer;
        private final Map<String, FieldNameType> indexedModel = new HashMap<>();
        private final Map<String, Integer> mapper = new HashMap<>();
        private final ConstructorParams constructor;
        private final Converter[] converters;

        public ConstructorGroupConverter(GroupType schema, ValueObjectReadRecordModelType<?> readModel,
                Consumer<Object> groupConsumer) {
            this.groupConsumer = groupConsumer;
            int constructorIdx = 0;
            for (var field : readModel.getFields()) {
                indexedModel.put(field.parquetFieldName(), field);
                mapper.put(field.parquetFieldName(), constructorIdx++);
            }
            this.constructor = constructorParams(readModel);
            this.converters = new Converter[schema.getFields().size()];

            int cont = 0;
            for (var schemaField : schema.getFields()) {
                String name = schemaField.getName();
                FieldNameType readField = indexedModel.get(name);
                int idx = mapper.get(name);
                Consumer<Object> consumer = constructor.consumer(idx);
                converters[cont++] = converterFor(schemaField, constructor, idx, consumer, readField);
            }
        }

        Converter converterFor(Type schemaField, ConstructorParams constructor, int index,
                Consumer<Object> consumer, FieldNameType readField) {
            if (schemaField.isRepetition(Repetition.REPEATED)) {
                return createSingleLevelConverter(schemaField, constructor, index, readField);
            }
            return createValueConverter(schemaField, readField.fieldType(), consumer);
        }

        Object getCurrentRecord() {
            return constructor.create();
        }

        @Override
        public Converter getConverter(int fieldIndex) {
            return converters[fieldIndex];
        }

        @Override
        public void start() {
            constructor.resetParams();
        }

        @Override
        public void end() {
            Object currentRecord = getCurrentRecord();
            groupConsumer.accept(currentRecord);
        }

    }

    /**
     * A record built by its canonical constructor keeps its values in typed slots,
     * as when it is read by reflection, so primitive components are not boxed. The
     * validation of the model guarantees that each field matches the component at
     * the same position. Any other constructor function receives an
     * {@code Object[]}.
     */
    private static ConstructorParams constructorParams(ValueObjectReadRecordModelType<?> readModel) {
        Class<?> targetClass = readModel.getClassType();
        if (isCanonicalConstructor(readModel.getConstructor(), targetClass)) {
            return new RecordConstructorParams(targetClass);
        }
        List<FieldType> fields = readModel.getFields().stream().map(FieldNameType::fieldType).toList();
        return new ConstructorParamsHolder(fields, readModel.getConstructor(), targetClass);
    }

    /**
     * {@link FieldTypes#canonicalConstructor(Class)} returns the same function for
     * each record class, so identity tells whether the model uses it.
     */
    private static boolean isCanonicalConstructor(Function<Object[], ?> constructor, Class<?> targetClass) {
        return targetClass != null && targetClass.isRecord()
                && constructor == FieldTypes.canonicalConstructor(targetClass);
    }

    private static class SetterGroupConverter extends GroupConverter {

        private final Consumer<Object> groupConsumer;
        private final Map<String, BeanReadField<?>> indexedModel;
        private final InstanceHolder instanceHolder;
        private final Converter[] converters;
        private final OneLevelCollections oneLevelCollections = new OneLevelCollections();

        SetterGroupConverter(GroupType schema, BeanReadRecordModelType<?> readModel, Consumer<Object> groupConsumer) {
            this.groupConsumer = groupConsumer;
            this.indexedModel = readModel.getFields().stream()
                    .collect(toMap(BeanReadField::parquetFieldName, identity()));
            this.instanceHolder = new InstanceHolder(readModel.getClassFactory(), readModel.getClassType());
            this.converters = new Converter[schema.getFields().size()];

            int cont = 0;
            for (var schemaField : schema.getFields()) {
                String name = schemaField.getName();
                BeanReadField<?> readField = indexedModel.get(name);
                @SuppressWarnings("unchecked")
                BiConsumer<Object, Object> setter = (BiConsumer<Object, Object>) readField.setter();
                Consumer<Object> consumer = value -> setter.accept(instanceHolder.getInstance(), value);
                converters[cont++] = converterFor(schemaField, readField.fieldType(), consumer);
            }
        }

        private Converter converterFor(Type schemaField, FieldType fieldType, Consumer<Object> consumer) {
            if (schemaField.isRepetition(Repetition.REPEATED)) {
                return oneLevelCollections.converterFor(schemaField, fieldType, consumer);
            }
            return createValueConverter(schemaField, fieldType, consumer);
        }

        Object getCurrentRecord() {
            return instanceHolder.getInstance();
        }

        @Override
        public Converter getConverter(int fieldIndex) {
            return converters[fieldIndex];
        }

        @Override
        public void start() {
            instanceHolder.newInstance();
            oneLevelCollections.reset();
        }

        @Override
        public void end() {
            oneLevelCollections.flush();
            Object currentRecord = getCurrentRecord();
            groupConsumer.accept(currentRecord);
        }

    }

    private static class ModelListConverter extends GroupConverter {

        private final Consumer<Object> groupConsumer;
        private final CollectionHolder collectionHolder;
        private final Converter converter;

        ModelListConverter(GroupType schema, CollectionType collectionType, Consumer<Object> groupConsumer) {
            this.groupConsumer = groupConsumer;
            this.collectionHolder = new CollectionHolder(collectionFactory(collectionType.implementation()));

            Type listChild = schema.getFields().get(0);
            boolean threeLevel = SchemaValidation.isThreeLevel(listChild);
            if (threeLevel) {
                converter = new ModelListIntermediateConverter(listChild, collectionType.type(), collectionHolder);
            } else {
                converter = createValueConverter(listChild, collectionType.type(), collectionHolder::add);
            }
        }

        @Override
        public Converter getConverter(int fieldIndex) {
            return converter;
        }

        @Override
        public void start() {
            collectionHolder.create();
        }

        @Override
        public void end() {
            groupConsumer.accept(collectionHolder.getCollection());
        }

    }

    private static class ModelListIntermediateConverter extends GroupConverter {

        private final CollectionHolder collectionHolder;
        private final Converter converter;
        private Object elementValue;

        ModelListIntermediateConverter(Type rootListType, FieldType parameterized, CollectionHolder collectionHolder) {
            this.collectionHolder = collectionHolder;
            List<Type> fields = rootListType.asGroupType().getFields();
            converter = createValueConverter(fields.get(0), parameterized, value -> elementValue = value);
        }

        @Override
        public Converter getConverter(int fieldIndex) {
            return converter;
        }

        @Override
        public void start() {
            elementValue = null;
        }

        @Override
        public void end() {
            collectionHolder.add(elementValue);
        }

    }

    /**
     * Creates the converter of a value that is not a 1-level collection: a record
     * field, a list element or a map value.
     *
     * Each converter is chosen only when the parquet type and the model type agree,
     * matching the checks of {@link ReadRecordModelSchemaFilter}. The filter
     * rejects any mismatch before reading, so the final exception is only reached
     * if both get out of sync.
     */
    private static Converter createValueConverter(Type parquetType, FieldType fieldType,
            Consumer<Object> consumer) {
        if (parquetType.isPrimitive()) {
            if (isGroupModel(fieldType)) {
                throw mismatch(parquetType, fieldType);
            }
            return buildPrimitiveConverter(parquetType, fieldType.getClassType(), consumer);
        }
        GroupType groupType = parquetType.asGroupType();
        LogicalTypeAnnotation logicalType = groupType.getLogicalTypeAnnotation();
        if (logicalType == listType()) {
            if (fieldType instanceof CollectionType collectionType) {
                return new ModelListConverter(groupType, collectionType, consumer);
            }
        } else if (logicalType == mapType()) {
            if (fieldType instanceof MapType mapType) {
                return new ModelMapConverter(groupType, mapType, consumer);
            }
        } else if (logicalType instanceof VariantLogicalTypeAnnotation && fieldType instanceof VariantType) {
            return new VariantConverter(groupType, consumer);
        } else if (fieldType instanceof ReadRecordModelType<?> recordType) {
            return createGroupConverter(groupType, recordType, consumer);
        }
        throw mismatch(parquetType, fieldType);
    }

    private static boolean isGroupModel(FieldType fieldType) {
        return fieldType instanceof CollectionType || fieldType instanceof MapType
                || fieldType instanceof VariantType || fieldType instanceof ReadRecordModelType<?>;
    }

    private static RecordTypeConversionException mismatch(Type parquetType, FieldType fieldType) {
        return new RecordTypeConversionException("Parquet " + describe(parquetType) + " '" + parquetType.getName()
                + "' can not be read as " + fieldType.getClassType().getName());
    }

    private static String describe(Type parquetType) {
        if (parquetType.isPrimitive()) {
            return "primitive " + parquetType.asPrimitiveType().getPrimitiveTypeName();
        }
        LogicalTypeAnnotation logicalType = parquetType.getLogicalTypeAnnotation();
        if (logicalType == listType()) {
            return "list";
        }
        if (logicalType == mapType()) {
            return "map";
        }
        if (logicalType instanceof VariantLogicalTypeAnnotation) {
            return "variant";
        }
        return "group";
    }

    /**
     *
     * Supports reading 1-level collection structure. The field has repeated
     * repetition, but is not declared with a list LogicalType.
     *
     * Examples:
     *
     * Repeated list integer: List<Integer>
     *
     * <pre>
     * repeated int32 sizes
     * </pre>
     *
     * Repeated list of status record: List<Status>
     *
     * <pre>
     * repeated group status {
     *   optional binary id (STRING);
     *   required boolean active;
     * }
     * </pre>
     *
     */
    private static Converter createSingleLevelConverter(Type parquetField, ConstructorParams constructor,
            int index, FieldNameType readField) {
        if (readField.fieldType() instanceof CollectionType coll) {
            var collectionFactory = collectionFactory(coll.implementation());

            Consumer<Object> consumer = v -> {
                Object currentCollection = constructor.get(index);
                if (currentCollection == null) {
                    currentCollection = collectionFactory.get();
                    constructor.set(index, currentCollection);
                }
                ((Collection) currentCollection).add(v);
            };
            return createSingleLevelElementConverter(parquetField, coll, consumer);
        }
        throw new RecordTypeConversionException("Unexpected single level collection schema");
    }

    /**
     * Builds the converter of each element of a 1-level collection, which hands
     * every element to {@code elementConsumer}.
     */
    private static Converter createSingleLevelElementConverter(Type parquetField, CollectionType coll,
            Consumer<Object> elementConsumer) {
        FieldType elementType = coll.type();
        if (elementType instanceof CollectionType) {
            throw new RecordTypeConversionException(
                    "1-level collections can not embed nested collections (List<List<?>>)");
        }
        if (elementType instanceof MapType asMap) {
            if (parquetField.isPrimitive() || !hasMapShape(parquetField.asGroupType())) {
                throw mismatch(parquetField, elementType);
            }
            return new ModelMapConverter(parquetField.asGroupType(), asMap, elementConsumer);
        }
        return createValueConverter(parquetField, elementType, elementConsumer);
    }

    private static class ModelMapConverter extends GroupConverter {

        private final Consumer<Object> groupConsumer;
        private final Converter converter;
        private final MapHolder mapHolder;

        ModelMapConverter(GroupType schema, MapType mapType, Consumer<Object> groupConsumer) {
            this.groupConsumer = groupConsumer;
            this.mapHolder = new MapHolder(mapFactory(mapType.implementation()));
            List<Type> fields = schema.getFields();
            if (fields.size() > 1) {
                throw new RecordTypeConversionException(schema.getName() + " MAP can not have more than one field");
            }
            GroupType mapChild = fields.get(0).asGroupType();
            this.converter = new ModelMapIntermediateConverter(mapType, mapChild, mapHolder);
        }

        @Override
        public Converter getConverter(int fieldIndex) {
            return converter;
        }

        @Override
        public void start() {
            mapHolder.create();
        }

        @Override
        public void end() {
            groupConsumer.accept(mapHolder.getMap());
        }

    }

    private static class ModelMapIntermediateConverter extends GroupConverter {

        private final Converter converterValue;
        private final Converter converterKey;
        private final MapHolder mapHolder;
        private Object elementValue;
        private Object elementKey;

        ModelMapIntermediateConverter(MapType mapType, GroupType schema, MapHolder mapHolder) {
            this.mapHolder = mapHolder;

            List<Type> fields = schema.getFields();
            if (fields.size() != 2) {
                throw new RecordTypeConversionException(schema.getName() + " MAP child element must have two fields");
            }

            // Key
            Type mapKeyType = fields.get(0);
            FieldType mapKeyActualType = mapType.keyType();
            if (isGroupModel(mapKeyActualType) && !(mapKeyActualType instanceof ReadRecordModelType<?>)) {
                throw new RecordTypeConversionException(
                        mapKeyActualType.getClassType().getName() + " is not a valid key for a Map");
            }
            converterKey = createValueConverter(mapKeyType, mapKeyActualType, this::consumeKey);

            // Value
            converterValue = createValueConverter(fields.get(1), mapType.valueType(), this::consumeValue);
        }

        @Override
        public Converter getConverter(int fieldIndex) {
            if (fieldIndex == 0) {
                return converterKey;
            }
            return converterValue;
        }

        @Override
        public void start() {
            elementKey = null;
            elementValue = null;
        }

        @Override
        public void end() {
            mapHolder.put(elementKey, elementValue);
        }

        private void consumeKey(Object value) {
            elementKey = value;
        }

        private void consumeValue(Object value) {
            elementValue = value;
        }

    }

    /**
     * Accumulates the values of the current row in a single {@code Object[]} that is
     * reused for every row: {@link #resetParams()} restores the defaults and the
     * converters write each value by index.
     *
     * {@link #create()} hands that array directly to the constructor function,
     * which reads it while building the instance, so no defensive copy is made per
     * row.
     */
    private static class ConstructorParamsHolder implements ConstructorParams {

        private final Object[] defaultParamsValues;
        private final Object[] c;
        private final Function<Object[], ?> constructor;
        private final Class<?> targetClass;

        public ConstructorParamsHolder(List<FieldType> fields, Function<Object[], ?> constructor,
                Class<?> targetClass) {
            this.defaultParamsValues = createDefaultConstructorParams(fields, targetClass);
            this.c = new Object[fields.size()];
            this.constructor = constructor;
            this.targetClass = targetClass;
        }

        @Override
        public Consumer<Object> consumer(int idx) {
            return value -> c[idx] = value;
        }

        @Override
        public void set(int idx, Object value) {
            c[idx] = value;
        }

        @Override
        public Object get(int idx) {
            return c[idx];
        }

        @Override
        public void resetParams() {
            System.arraycopy(defaultParamsValues, 0, c, 0, defaultParamsValues.length);
        }

        @Override
        public Object create() {
            try {
                return constructor.apply(c);
            } catch (RuntimeException e) {
                throw new IllegalStateException(
                        "Error creating an instance of " + targetClass.getName() + ": " + e, e);
            }
        }

        private static Object[] createDefaultConstructorParams(List<FieldType> fields, Class<?> targetClass) {
            Class<?>[] recordParameterTypes = constructorParameterTypes(targetClass);
            Object[] defaultParams = new Object[fields.size()];
            for (int i = 0; i < fields.size(); i++) {
                FieldType type = fields.get(i);
                if (recordParameterTypes != null) {
                    defaultParams[i] = getMissingParquetAttrFromRecordField(recordParameterTypes[i]);
                } else {
                    defaultParams[i] = type.isNotNull() ? getMissingParquetAttr(type) : null;
                }
            }
            return defaultParams;
        }

        private static Class<?>[] constructorParameterTypes(Class<?> type) {
            if (type == null || !type.isRecord()) {
                return null;
            }
            return Stream.of(type.getRecordComponents())
                    .map(RecordComponent::getType)
                    .toArray(Class<?>[]::new);
        }

        private static Object getMissingParquetAttrFromRecordField(Class<?> type) {
            if (!type.isPrimitive()) {
                return null;
            }
            return switch (type.getName()) {
            case "byte" -> (byte) 0;
            case "short" -> (short) 0;
            case "int" -> 0;
            case "long" -> 0L;
            case "double" -> 0.0;
            case "float" -> 0.0F;
            case "boolean" -> false;
            default -> null;
            };
        }

        private static Object getMissingParquetAttr(FieldType type) {
            if (type instanceof ByteType) {
                return (byte) 0;
            } else if (type instanceof ShortType) {
                return (short) 0;
            } else if (type instanceof IntegerType) {
                return 0;
            } else if (type instanceof LongType) {
                return 0L;
            } else if (type instanceof DoubleType) {
                return 0.0;
            } else if (type instanceof FloatType) {
                return 0.0F;
            } else if (type instanceof BooleanType) {
                return false;
            }
            return null;
        }

    }

    private static class InstanceHolder {

        private final Supplier<?> classFactory;
        private final Class<?> targetClass;

        private Object instance;

        public InstanceHolder(Supplier<?> classFactory, Class<?> targetClass) {
            this.classFactory = classFactory;
            this.targetClass = targetClass;
        }

        public void newInstance() {
            try {
                this.instance = classFactory.get();
            } catch (RuntimeException e) {
                throw new IllegalStateException(
                        "Error creating an instance of " + targetClass.getName() + ": " + e, e);
            }
        }

        public Object getInstance() {
            return instance;
        }

    }

    /**
     * Supports 1-level collections in bean models.
     *
     * In a 1-level collection every element arrives as a repetition of the field in
     * the parent group, with no group of its own to mark where the collection ends.
     * The elements of each field are accumulated in a collection that lives for the
     * current row, and the setter is called once, when the parent group ends.
     */
    private static class OneLevelCollections {

        private final List<OneLevelCollectionHolder> oneLevelCollections = new ArrayList<>();

        /**
         * Creates the converter of the elements of a 1-level collection field, whose
         * collection is assigned with {@code setter} when {@link #flush()} is called.
         */
        Converter converterFor(Type schemaField, FieldType fieldType, Consumer<Object> setter) {
            if (!(fieldType instanceof CollectionType coll)) {
                throw new RecordTypeConversionException(
                        "Repeated field " + schemaField.getName() + " is not mapped to a collection");
            }
            var holder = new OneLevelCollectionHolder(collectionFactory(coll.implementation()), setter);
            oneLevelCollections.add(holder);
            return createSingleLevelElementConverter(schemaField, coll, holder::add);
        }

        void reset() {
            for (var holder : oneLevelCollections) {
                holder.reset();
            }
        }

        void flush() {
            for (var holder : oneLevelCollections) {
                holder.flush();
            }
        }

        private static class OneLevelCollectionHolder {

            private final Supplier<Collection<Object>> collectionFactory;
            private final Consumer<Object> setter;
            private Collection<Object> collection;

            OneLevelCollectionHolder(Supplier<Collection<Object>> collectionFactory, Consumer<Object> setter) {
                this.collectionFactory = collectionFactory;
                this.setter = setter;
            }

            void reset() {
                collection = null;
            }

            void add(Object value) {
                if (collection == null) {
                    collection = collectionFactory.get();
                }
                collection.add(value);
            }

            /**
             * Assigns the collection only when the row had elements. A 1-level structure
             * can not tell an empty collection from a null one, so the setter is not
             * called and the bean keeps the value its factory gave it, matching the null
             * that the value object model passes to the constructor.
             */
            void flush() {
                if (collection != null) {
                    setter.accept(collection);
                }
            }

        }

    }

}