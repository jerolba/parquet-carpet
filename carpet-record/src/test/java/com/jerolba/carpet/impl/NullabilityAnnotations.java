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
package com.jerolba.carpet.impl;

import static java.lang.annotation.ElementType.RECORD_COMPONENT;
import static java.lang.annotation.ElementType.TYPE_USE;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Not null annotations like the ones declared by other libraries, to test that
 * Carpet recognizes them by name wherever Java stores them.
 */
public final class NullabilityAnnotations {

    private NullabilityAnnotations() {
    }

    /**
     * Same shape as {@code org.jspecify.annotations.NonNull}: it is only a type
     * annotation, so Java doesn't keep it as an annotation of the record component.
     */
    @Target(TYPE_USE)
    @Retention(RetentionPolicy.RUNTIME)
    public @interface NonNull {
    }

    /**
     * Declared only on the record component.
     */
    @Target(RECORD_COMPONENT)
    @Retention(RetentionPolicy.RUNTIME)
    public @interface NotNull {
    }

}
