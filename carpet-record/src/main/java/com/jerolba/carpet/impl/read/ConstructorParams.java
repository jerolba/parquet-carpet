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

import java.util.function.Consumer;

/**
 * Accumulates the values of the current row of a group and builds its instance
 * with them through a constructor.
 *
 * {@link RecordConstructorParams} keeps the values of a record in typed slots,
 * so primitive components are never boxed. A read model with a constructor
 * function of its own receives the values in an {@code Object[]}.
 */
interface ConstructorParams {

    /**
     * Returns the consumer that writes the value of the argument {@code idx}. A
     * primitive argument may also implement the matching
     * {@link com.jerolba.carpet.impl.read.converter.PrimitiveSink}, so its
     * converter does not box the value.
     */
    Consumer<Object> consumer(int idx);

    void set(int idx, Object value);

    Object get(int idx);

    /**
     * Restores the values of a missing column before each row.
     */
    void resetParams();

    Object create();

}
