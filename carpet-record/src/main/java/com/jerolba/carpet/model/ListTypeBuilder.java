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

import java.util.List;

public class ListTypeBuilder {

    private final boolean notNull;
    private final Integer fieldId;

    ListTypeBuilder() {
        this(false, null);
    }

    private ListTypeBuilder(boolean notNull, Integer fieldId) {
        this.notNull = notNull;
        this.fieldId = fieldId;
    }

    public ListTypeBuilder notNull() {
        return new ListTypeBuilder(true, fieldId);
    }

    public ListTypeBuilder fieldId(Integer fieldId) {
        return new ListTypeBuilder(notNull, fieldId);
    }

    public ListType ofType(FieldType type) {
        return new ListType(notNull, fieldId, type, List.class);
    }

}