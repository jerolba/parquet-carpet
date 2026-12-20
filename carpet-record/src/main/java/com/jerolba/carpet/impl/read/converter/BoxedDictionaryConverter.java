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
import org.apache.parquet.io.api.PrimitiveConverter;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

/**
 * Base of the converters of a numeric column, which hand values to a primitive
 * slot or, when the consumer needs an object (a boxed record component, a
 * collection element or a map value), box them.
 *
 * Only a converter that boxes supports dictionaries: it boxes each dictionary
 * entry once, so every row with the same value receives the same instance
 * instead of a new box. A parquet dictionary only holds values present in its
 * column chunk, so this never boxes more values than the rows would. A
 * primitive slot gains nothing from it: parquet-mr already decodes the
 * dictionary from a primitive array without allocating.
 */
public abstract class BoxedDictionaryConverter extends PrimitiveConverter {

    protected final PrimitiveTypeName columnType;
    private final Consumer<Object> consumer;
    private final boolean boxed;
    private Object[] dict;

    /**
     * @param boxed whether the consumer needs boxed values, that is, it is not the
     *              {@link PrimitiveSink} of the converter's type
     */
    protected BoxedDictionaryConverter(Consumer<Object> consumer, PrimitiveTypeName columnType, boolean boxed) {
        this.consumer = consumer;
        this.columnType = columnType;
        this.boxed = boxed;
    }

    @Override
    public final boolean hasDictionarySupport() {
        return boxed;
    }

    @Override
    public final void setDictionary(Dictionary dictionary) {
        int maxId = dictionary.getMaxId();
        Object[] values = new Object[maxId + 1];
        for (int i = 0; i <= maxId; i++) {
            values[i] = decode(dictionary, i);
        }
        dict = values;
    }

    @Override
    public final void addValueFromDictionary(int dictionaryId) {
        consumer.accept(dict[dictionaryId]);
    }

    /**
     * Decodes the entry {@code id} of the dictionary, read as the column type, and
     * boxes it in the type of the converter.
     */
    protected abstract Object decode(Dictionary dictionary, int id);

    protected final IllegalStateException unsupported(String target) {
        return new IllegalStateException("Can not convert " + columnType + " to " + target);
    }

}
