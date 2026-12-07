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

import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;

class ReadReflectionTest {

    public static class WithDefaultConstructor {

        public WithDefaultConstructor() {
        }
    }

    public static class WithoutDefaultConstructor {

        public WithoutDefaultConstructor(int value) {
        }
    }

    @Test
    void defaultConstructorIsBuiltOncePerClass() {
        Supplier<WithDefaultConstructor> first = ReadReflection.getDefaultConstructor(WithDefaultConstructor.class);
        Supplier<WithDefaultConstructor> second = ReadReflection.getDefaultConstructor(WithDefaultConstructor.class);

        assertSame(first, second);
    }

    @Test
    void defaultConstructorCreatesANewInstancePerCall() {
        var factory = ReadReflection.getDefaultConstructor(WithDefaultConstructor.class);

        assertNotSame(factory.get(), factory.get());
    }

    @Test
    void customCollectionImplementationUsesTheCachedFactory() {
        Supplier<Collection<Object>> first = ReadReflection.collectionFactory(TreeSet.class);
        Supplier<Collection<Object>> second = ReadReflection.collectionFactory(TreeSet.class);

        assertSame(first, second);
        assertTrue(first.get() instanceof TreeSet);
        assertNotSame(first.get(), first.get());
    }

    @Test
    void knownImplementationsAreNotReflective() {
        assertTrue(ReadReflection.collectionFactory(ArrayList.class).get() instanceof ArrayList);
        Map<Object, Object> map = ReadReflection.mapFactory(HashMap.class).get();
        assertTrue(map instanceof HashMap);
    }

    @Test
    void classWithoutDefaultConstructorIsRejected() {
        var exception = assertThrows(IllegalArgumentException.class,
                () -> ReadReflection.getDefaultConstructor(WithoutDefaultConstructor.class));
        assertTrue(exception.getMessage().startsWith(WithoutDefaultConstructor.class.getName()
                + " can not be instantiated"), exception.getMessage());
    }

}
