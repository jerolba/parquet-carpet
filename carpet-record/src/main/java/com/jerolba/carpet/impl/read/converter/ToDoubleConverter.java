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
package com.jerolba.carpet.impl.read.converter;

import java.util.function.Consumer;

import org.apache.parquet.column.Dictionary;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

/**
 * Converts a numeric column to {@code double}, or to {@link Double} when the
 * consumer is not a {@link PrimitiveSink.OfDouble}.
 */
public class ToDoubleConverter extends BoxedDictionaryConverter {

    private final PrimitiveSink.OfDouble sink;

    public ToDoubleConverter(Consumer<Object> consumer, PrimitiveTypeName columnType) {
        super(consumer, columnType, !(consumer instanceof PrimitiveSink.OfDouble));
        this.sink = PrimitiveSink.ofDouble(consumer);
    }

    @Override
    public void addLong(long value) {
        sink.accept((double) value);
    }

    @Override
    public void addInt(int value) {
        sink.accept((double) value);
    }

    @Override
    public void addDouble(double value) {
        sink.accept(value);
    }

    @Override
    public void addFloat(float value) {
        sink.accept((double) value);
    }

    @Override
    protected Object decode(Dictionary dictionary, int id) {
        return switch (columnType) {
        case DOUBLE -> dictionary.decodeToDouble(id);
        case FLOAT -> (double) dictionary.decodeToFloat(id);
        case INT32 -> (double) dictionary.decodeToInt(id);
        case INT64 -> (double) dictionary.decodeToLong(id);
        default -> throw unsupported("Double");
        };
    }

}
