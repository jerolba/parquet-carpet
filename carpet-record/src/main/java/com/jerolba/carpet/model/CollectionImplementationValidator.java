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

import java.lang.reflect.Modifier;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Validates the collection implementation classes accepted by {@link ListType},
 * {@link SetType} and {@link MapType}.
 *
 * The implementation is only used when reading, where the reader instantiates
 * it with a public no-argument constructor. Accepting an incompatible or
 * non-instantiable class here would fail later, while reading the file.
 */
final class CollectionImplementationValidator {

    private CollectionImplementationValidator() {
    }

    static void requireListImplementation(Class<?> implementation) {
        requireImplementation(implementation, List.class, "List");
    }

    static void requireSetImplementation(Class<?> implementation) {
        requireImplementation(implementation, Set.class, "Set");
    }

    static void requireMapImplementation(Class<?> implementation) {
        requireImplementation(implementation, Map.class, "Map");
    }

    private static void requireImplementation(Class<?> implementation, Class<?> collectionType, String name) {
        if (implementation == null) {
            throw new IllegalArgumentException(name + " type implementation can not be null");
        }
        if (!collectionType.isAssignableFrom(implementation)) {
            throw new IllegalArgumentException(
                    implementation.getName() + " is not a " + collectionType.getName());
        }
        if (implementation.equals(collectionType)) {
            return;
        }
        if (Modifier.isAbstract(implementation.getModifiers())) {
            throw new IllegalArgumentException(
                    implementation.getName() + " must be a concrete class");
        }
        if (!isPubliclyAccessible(implementation)) {
            throw new IllegalArgumentException(
                    implementation.getName() + " must be a public class");
        }
        try {
            implementation.getConstructor();
        } catch (NoSuchMethodException e) {
            throw new IllegalArgumentException(
                    implementation.getName() + " must have a public no-arg constructor", e);
        }
    }

    private static boolean isPubliclyAccessible(Class<?> type) {
        for (Class<?> current = type; current != null; current = current.getEnclosingClass()) {
            if (!Modifier.isPublic(current.getModifiers())) {
                return false;
            }
        }
        return true;
    }

}
