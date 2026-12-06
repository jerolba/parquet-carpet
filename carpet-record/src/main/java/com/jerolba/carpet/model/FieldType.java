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

public sealed interface FieldType
        permits BooleanType, ByteType, ShortType, IntegerType,
        LongType, FloatType, DoubleType, StringType, BinaryType, EnumType,
        UuidType, BigDecimalType, LocalDateType, LocalTimeType,
        LocalDateTimeType, InstantType, GeometryType, VariantType,
        CollectionType, ListType, SetType, MapType,
        WriteRecordModelType, ReadRecordModelType {

    boolean isNotNull();

    Integer fieldId();

    Class<?> getClassType();

}
