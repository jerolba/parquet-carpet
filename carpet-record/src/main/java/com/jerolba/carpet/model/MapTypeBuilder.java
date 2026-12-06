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

import java.util.Map;

public class MapTypeBuilder {

    private final boolean notNull;
    private final Integer fieldId;

    MapTypeBuilder() {
        this(false, null);
    }

    private MapTypeBuilder(boolean notNull, Integer fieldId) {
        this.notNull = notNull;
        this.fieldId = fieldId;
    }

    public MapTypeBuilder notNull() {
        return new MapTypeBuilder(true, fieldId);
    }

    public MapTypeBuilder fieldId(Integer fieldId) {
        return new MapTypeBuilder(notNull, fieldId);
    }

    public MapType ofTypes(FieldType keyType, FieldType valueType) {
        return new MapType(notNull, fieldId, keyType, valueType, Map.class);
    }

}