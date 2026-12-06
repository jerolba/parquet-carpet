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

import java.util.function.Function;

public class FieldTypes {

    public static final BooleanType BOOLEAN = new BooleanType(false, null);
    public static final ByteType BYTE = new ByteType(false, null);
    public static final ShortType SHORT = new ShortType(false, null);
    public static final IntegerType INTEGER = new IntegerType(false, null);
    public static final LongType LONG = new LongType(false, null);
    public static final FloatType FLOAT = new FloatType(false, null);
    public static final DoubleType DOUBLE = new DoubleType(false, null);
    public static final StringType STRING = new StringType(false, null, null);
    public static final BinaryType BINARY = new BinaryType(false, null);
    public static final EnumTypeBuilder ENUM = new EnumTypeBuilder();
    public static final GeometryTypeBuilder GEOMETRY = new GeometryTypeBuilder();
    public static final UuidType UUID = new UuidType(false, null);
    public static final BigDecimalType BIG_DECIMAL = new BigDecimalType(false, null, null, null, null);
    public static final LocalDateType LOCAL_DATE = new LocalDateType(false, null);
    public static final LocalTimeType LOCAL_TIME = new LocalTimeType(false, null);
    public static final LocalDateTimeType LOCAL_DATE_TIME = new LocalDateTimeType(false, null);
    public static final InstantType INSTANT = new InstantType(false, null);
    public static final VariantType VARIANT = new VariantType(false, null);
    public static final ListTypeBuilder LIST = new ListTypeBuilder();
    public static final SetTypeBuilder SET = new SetTypeBuilder();
    public static final MapTypeBuilder MAP = new MapTypeBuilder();

    public static <T> WriteRecordModelType<T> writeRecordModel(Class<T> entityClass) {
        return WriteRecordModelType.writeRecordModel(entityClass);
    }

    public static <T> ReadRecordModelTypeBuilder<T> readRecordModel(Class<T> entityClass) {
        return new ReadRecordModelTypeBuilder<>(entityClass);
    }

    /**
     * Returns a cached constructor function that instantiates the record using its
     * canonical constructor and unboxes primitive arguments. Useful as an explicit
     * constructor for {@link ReadRecordModelTypeBuilder#valueObjectType(Function)}.
     *
     * @param <T>         the record type
     * @param entityClass the record class
     * @return a function that creates instances from the field values
     */
    public static <T> Function<Object[], T> canonicalConstructor(Class<T> entityClass) {
        return CanonicalConstructor.of(entityClass);
    }

    private FieldTypes() {
    }

}
