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

import static com.jerolba.carpet.model.FieldTypes.INTEGER;
import static com.jerolba.carpet.model.FieldTypes.LIST;
import static com.jerolba.carpet.model.FieldTypes.MAP;
import static com.jerolba.carpet.model.FieldTypes.SET;
import static com.jerolba.carpet.model.FieldTypes.STRING;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.AbstractList;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;

import org.junit.jupiter.api.Test;

class CollectionTypeTest {

    public static class NoDefaultConstructorList extends ArrayList<String> {
        private static final long serialVersionUID = 1L;

        public NoDefaultConstructorList(int initialCapacity) {
            super(initialCapacity);
        }
    }

    static class PackagePrivateList extends ArrayList<String> {
        private static final long serialVersionUID = 1L;
    }

    public static class PublicListInNonPublicClass extends ArrayList<String> {
        private static final long serialVersionUID = 1L;
    }

    @Test
    void defaultsToCollectionInterfaces() {
        assertEquals(List.class, LIST.ofType(STRING).implementation());
        assertEquals(Set.class, SET.ofType(STRING).implementation());
        assertEquals(Map.class, MAP.ofTypes(STRING, INTEGER).implementation());
    }

    @Test
    void acceptsConcreteImplementations() {
        assertEquals(ArrayList.class, LIST.ofType(STRING).implementedBy(ArrayList.class).implementation());
        assertEquals(LinkedList.class, LIST.ofType(STRING).implementedBy(LinkedList.class).implementation());
        assertEquals(TreeSet.class, SET.ofType(INTEGER).implementedBy(TreeSet.class).implementation());
        assertEquals(LinkedHashMap.class,
                MAP.ofTypes(STRING, INTEGER).implementedBy(LinkedHashMap.class).implementation());
    }

    @Test
    void implementationCanNotBeNull() {
        assertThrows(IllegalArgumentException.class, () -> new ListType(false, null, STRING, null));
        assertThrows(IllegalArgumentException.class, () -> new SetType(false, null, STRING, null));
        assertThrows(IllegalArgumentException.class, () -> new MapType(false, null, STRING, INTEGER, null));
    }

    @Test
    void listImplementationMustBeAList() {
        var exception = assertThrows(IllegalArgumentException.class,
                () -> new ListType(false, null, STRING, Set.class));

        assertTrue(exception.getMessage().contains(Set.class.getName()));
    }

    @Test
    void setImplementationMustBeASet() {
        var exception = assertThrows(IllegalArgumentException.class,
                () -> new SetType(false, null, STRING, List.class));

        assertTrue(exception.getMessage().contains(List.class.getName()));
    }

    @Test
    void mapImplementationMustBeAMap() {
        var exception = assertThrows(IllegalArgumentException.class,
                () -> new MapType(false, null, STRING, INTEGER, ArrayList.class));

        assertTrue(exception.getMessage().contains("not a java.util.Map"));
    }

    @Test
    void rejectsAbstractImplementations() {
        assertThrows(IllegalArgumentException.class, () -> LIST.ofType(STRING).implementedBy(AbstractList.class));
        assertThrows(IllegalArgumentException.class, () -> SET.ofType(INTEGER).implementedBy(SortedSet.class));
    }

    @Test
    void rejectsImplementationsWithoutPublicNoArgConstructor() {
        assertThrows(IllegalArgumentException.class,
                () -> LIST.ofType(STRING).implementedBy(NoDefaultConstructorList.class));
    }

    @Test
    void rejectsNonPublicImplementations() {
        assertThrows(IllegalArgumentException.class,
                () -> LIST.ofType(STRING).implementedBy(PackagePrivateList.class));
        assertThrows(IllegalArgumentException.class,
                () -> LIST.ofType(STRING).implementedBy(PublicListInNonPublicClass.class));
    }

    @Test
    void implementedByKeepsOtherProperties() {
        ListType list = LIST.ofType(STRING).notNull().fieldId(7).implementedBy(ArrayList.class);

        assertTrue(list.isNotNull());
        assertEquals(7, list.fieldId());
        assertEquals(ArrayList.class, list.implementation());
    }

}
