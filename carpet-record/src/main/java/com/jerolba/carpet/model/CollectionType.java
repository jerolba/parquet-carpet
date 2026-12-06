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

public sealed interface CollectionType extends FieldType permits ListType, SetType {

    FieldType type();

    /**
     * Configures the implementation class for this collection type. This is used to
     * specify the concrete class that will be used to instantiate the collection
     * deserializing the type.
     *
     * If not specified, the default implementation will be used, which is
     * {@code java.util.ArrayList} for lists and {@code java.util.HashSet} for sets.
     * This is useful when you want to use a specific implementation of a collection
     * type, such as {@code java.util.LinkedList}, {@code java.util.TreeSet} or a
     * custom collection class that implements the required interface and defines an
     * empty constructor.
     *
     * @return the class of the collection implementation.
     */
    Class<?> implementation();

}