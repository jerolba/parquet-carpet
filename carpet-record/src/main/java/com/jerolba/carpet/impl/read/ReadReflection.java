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

import java.lang.invoke.CallSite;
import java.lang.invoke.LambdaMetafactory;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;
import java.util.stream.Stream;

public class ReadReflection {

    private static final ClassValue<Supplier<?>> DEFAULT_CONSTRUCTORS = new ClassValue<>() {
        @Override
        protected Supplier<?> computeValue(Class<?> type) {
            return createDefaultConstructor(type);
        }
    };

    public static Constructor<?> findConstructor(Class<?> recordClass) {
        Object[] componentsTypes = Stream.of(recordClass.getRecordComponents())
                .map(RecordComponent::getType)
                .toArray();
        Constructor<?>[] declaredConstructors = recordClass.getDeclaredConstructors();
        for (var c : declaredConstructors) {
            Class<?>[] parameterTypes = c.getParameterTypes();
            if (Arrays.equals(componentsTypes, parameterTypes, (c1, c2) -> c1.equals(c2) ? 0 : 1)) {
                c.setAccessible(true);
                return c;
            }
        }
        throw new IllegalStateException(recordClass.getName() + " record has an invalid constructor");
    }

    public static Supplier<Collection<Object>> collectionFactory(Class<?> type) {
        if (Set.class.isAssignableFrom(type)) {
            if (type.equals(Set.class)) {
                return HashSet::new;
            }
            if (type.equals(HashSet.class)) {
                return HashSet::new;
            }
            if (type.equals(LinkedHashSet.class)) {
                return LinkedHashSet::new;
            }
            return getDefaultConstructor(type);
        }
        if (List.class.isAssignableFrom(type)) {
            if (type.equals(List.class)) {
                return ArrayList::new;
            }
            if (type.equals(LinkedList.class)) {
                return LinkedList::new;
            }
            return getDefaultConstructor(type);

        }
        return ArrayList::new;
    }

    public static Supplier<Map<Object, Object>> mapFactory(Class<?> type) {
        if (Map.class.isAssignableFrom(type)) {
            if (type.equals(Map.class)) {
                return HashMap::new;
            }
            if (type.equals(LinkedHashMap.class)) {
                return LinkedHashMap::new;
            }
            if (type.equals(TreeMap.class)) {
                return TreeMap::new;
            }
            return getDefaultConstructor(type);
        }
        return HashMap::new;
    }

    /**
     * Returns a factory that instantiates {@code type} with its public no-argument
     * constructor.
     *
     * The factory is built once per class and cached, so the class is not looked up
     * again. It is generated with {@link LambdaMetafactory} when the class can be
     * linked, so calling it does not go through
     * {@link Constructor#newInstance()}: the collections created with a custom
     * {@code implementedBy} class are built with a direct call instead of
     * reflecting for every row.
     *
     * @param <T>  the type to instantiate
     * @param type the class to instantiate
     * @return a cached factory for the given class
     */
    @SuppressWarnings("unchecked")
    public static <T> Supplier<T> getDefaultConstructor(Class<?> type) {
        return (Supplier<T>) DEFAULT_CONSTRUCTORS.get(type);
    }

    private static Supplier<?> createDefaultConstructor(Class<?> type) {
        Constructor<?> constructor;
        try {
            constructor = type.getConstructor();
        } catch (NoSuchMethodException | SecurityException e) {
            throw new IllegalArgumentException(type.getName()
                    + " can not be instantiated to read a collection or map: it doesn't have a public empty constructor",
                    e);
        }
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            MethodHandle methodHandle = lookup.unreflectConstructor(constructor);
            CallSite callSite = LambdaMetafactory.metafactory(
                    lookup,
                    "get",
                    MethodType.methodType(Supplier.class),
                    MethodType.methodType(Object.class),
                    methodHandle,
                    MethodType.methodType(type));
            return (Supplier<?>) callSite.getTarget().invoke();
        } catch (Throwable e) {
            // Not every class can be linked without a lookup with enough access.
            return reflectiveConstructor(type, constructor);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> Supplier<T> reflectiveConstructor(Class<?> type, Constructor<?> constructor) {
        return () -> {
            try {
                return (T) constructor.newInstance();
            } catch (InstantiationException | IllegalAccessException | IllegalArgumentException
                    | InvocationTargetException e) {
                throw new IllegalStateException(type.getName() + " class can not be instantiated", e);
            }
        };
    }

}
