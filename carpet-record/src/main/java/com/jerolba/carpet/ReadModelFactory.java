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
package com.jerolba.carpet;

import org.apache.parquet.conf.ParquetConfiguration;
import org.apache.parquet.schema.MessageType;

import com.jerolba.carpet.impl.read.CarpetReadConfiguration;
import com.jerolba.carpet.model.ReadRecordModelType;

@FunctionalInterface
public interface ReadModelFactory<T> {

    /**
     * Context provided to the {@link ReadModelFactory} during initialization.
     * <p>
     * The following configuration options from {@link CarpetReadConfiguration}
     * remain applicable when using read models:
     * <ul>
     * <li>{@code failOnMissingColumn} — controls whether missing columns in the
     * schema cause an error</li>
     * <li>{@code failNarrowingPrimitiveConversion} — controls whether narrowing
     * type conversions are rejected</li>
     * <li>{@code failOnNullForPrimitives} — controls whether optional columns
     * mapped to a type declared with {@code notNull()} are rejected. It plays the
     * role that primitive components and {@code @NotNull} annotations have when
     * reading records, so it applies to any type of the model declared as not
     * null, even if its Java type is a boxed one: columns, list elements and map
     * keys and values. Types not declared as not null never fail</li>
     * </ul>
     * The {@code fieldMatchingStrategy} option does <b>not</b> apply to read
     * models, since field names are explicitly defined by the model rather than
     * matched by convention.
     */
    record ReadConfigurationContext(CarpetReadConfiguration carpetReadConfiguration,
            ParquetConfiguration parquetConfiguration) {
    }

    ReadRecordModelType<T> create(Class<T> readClass, MessageType schema,
            ReadConfigurationContext readConfigurationContext);

}
