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

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.RecordComponent;
import java.util.function.Function;
import java.util.stream.Stream;

final class CanonicalConstructor {

    private static final ClassValue<Function<Object[], ?>> CACHE = new ClassValue<>() {
        @Override
        protected Function<Object[], ?> computeValue(Class<?> type) {
            return create(type);
        }
    };

    private CanonicalConstructor() {
    }

    static <T> Function<Object[], T> of(Class<T> type) {
        if (type == null) {
            throw new IllegalArgumentException("Record class can not be null");
        }
        if (!type.isRecord()) {
            throw new IllegalArgumentException(type.getName() + " is not a record. "
                    + "Use valueObjectType(Function<Object[], T>) to provide a constructor");
        }
        @SuppressWarnings("unchecked")
        Function<Object[], T> constructor = (Function<Object[], T>) CACHE.get(type);
        return constructor;
    }

    private static Function<Object[], ?> create(Class<?> type) {
        Class<?>[] parameterTypes = componentTypes(type);
        MethodHandle constructor;
        try {
            constructor = MethodHandles.privateLookupIn(type, MethodHandles.lookup())
                    .findConstructor(type, MethodType.methodType(void.class, parameterTypes));
        } catch (NoSuchMethodException | IllegalAccessException e) {
            throw new IllegalArgumentException(
                    "Can not access the canonical constructor of " + type.getName(), e);
        }
        MethodHandle spreader = constructor
                .asSpreader(Object[].class, parameterTypes.length)
                .asType(MethodType.methodType(Object.class, Object[].class));
        return args -> {
            try {
                return spreader.invokeExact(args);
            } catch (RuntimeException | Error e) {
                throw e;
            } catch (Throwable t) {
                throw new IllegalStateException("Can not create an instance of " + type.getName(), t);
            }
        };
    }

    static Class<?>[] componentTypes(Class<?> type) {
        return Stream.of(type.getRecordComponents())
                .map(RecordComponent::getType)
                .toArray(Class<?>[]::new);
    }
}
