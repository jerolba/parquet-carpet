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

/**
 * Receivers of unboxed values from the primitive converters.
 *
 * Converters are built with a {@code Consumer<Object>}. When that consumer also
 * implements the sink of the converter's primitive type, the converter hands it
 * the raw value and no box is allocated. Otherwise the value is boxed and passed
 * to the consumer, as the field type (or the collection holding it) requires an
 * object.
 */
public final class PrimitiveSink {

    private PrimitiveSink() {
    }

    @FunctionalInterface
    public interface OfInt {
        void accept(int value);
    }

    @FunctionalInterface
    public interface OfLong {
        void accept(long value);
    }

    @FunctionalInterface
    public interface OfDouble {
        void accept(double value);
    }

    @FunctionalInterface
    public interface OfFloat {
        void accept(float value);
    }

    @FunctionalInterface
    public interface OfBoolean {
        void accept(boolean value);
    }

    @FunctionalInterface
    public interface OfShort {
        void accept(short value);
    }

    @FunctionalInterface
    public interface OfByte {
        void accept(byte value);
    }

    static OfInt ofInt(Consumer<Object> consumer) {
        return consumer instanceof OfInt sink ? sink : value -> consumer.accept(value);
    }

    static OfLong ofLong(Consumer<Object> consumer) {
        return consumer instanceof OfLong sink ? sink : value -> consumer.accept(value);
    }

    static OfDouble ofDouble(Consumer<Object> consumer) {
        return consumer instanceof OfDouble sink ? sink : value -> consumer.accept(value);
    }

    static OfFloat ofFloat(Consumer<Object> consumer) {
        return consumer instanceof OfFloat sink ? sink : value -> consumer.accept(value);
    }

    static OfBoolean ofBoolean(Consumer<Object> consumer) {
        return consumer instanceof OfBoolean sink ? sink : value -> consumer.accept(value);
    }

    static OfShort ofShort(Consumer<Object> consumer) {
        return consumer instanceof OfShort sink ? sink : value -> consumer.accept(value);
    }

    static OfByte ofByte(Consumer<Object> consumer) {
        return consumer instanceof OfByte sink ? sink : value -> consumer.accept(value);
    }

}
