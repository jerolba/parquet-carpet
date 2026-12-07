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

/**
 * Accumulates the values of the current row in a single {@code Object[]} that is
 * reused for every row: {@link #resetParams()} restores the defaults and the
 * converters write each value by index.
 *
 * {@link #create()} hands that array directly to the constructor, which reads it
 * while building the instance, so no defensive copy is made per row.
 */
abstract class ByConstructorBuild {

    protected final Object[] defaultParamsValues;
    protected final Object[] c;

    ByConstructorBuild(Object[] defaultParamsValues, Object[] c) {
        this.defaultParamsValues = defaultParamsValues;
        this.c = c;
    }

    public abstract Object create();

    public void set(int idx, Object value) {
        c[idx] = value;
    }

    public Object get(int idx) {
        return c[idx];
    }

    public void resetParams() {
        System.arraycopy(defaultParamsValues, 0, c, 0, defaultParamsValues.length);
    }

}
