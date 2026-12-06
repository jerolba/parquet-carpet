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

import static java.util.Objects.requireNonNull;

import java.util.function.Function;
import java.util.function.Supplier;

public class ReadRecordModelTypeBuilder<T> {

    private final Class<T> entityClass;

    ReadRecordModelTypeBuilder(Class<T> entityClass) {
        this.entityClass = requireNonNull(entityClass, "entityClass");
    }

    /**
     * Creates a value object read model with an explicit constructor. Use it for
     * non-record value objects.
     *
     * For records, prefer {@link FieldTypes#canonicalConstructor(Class)}: it
     * resolves the canonical constructor once and invokes it through a method
     * handle, while calling {@code Constructor.newInstance()} from the constructor
     * function reflects once per row.
     *
     * <h4>Values of absent fields</h4>
     *
     * The array received by the constructor function has one position per
     * {@code withField} call, in declaration order. A position stays at its default
     * when the column is missing from the file (with {@code failOnMissingColumn}
     * disabled) or when the row has a null in it.
     *
     * For records the default is decided by the type of the record component: the
     * default value of the primitive ({@code 0}, {@code 0.0}, {@code false}) for
     * primitive components, and {@code null} for any other, whether or not the field
     * is declared {@code notNull()}.
     *
     * For any other class the parameter types of the constructor are unknown, so the
     * default is decided by the model: a field declared with {@code notNull()} is
     * assumed to be a primitive parameter and receives the default value of its
     * type ({@code null} for types that have no primitive, such as strings), and any
     * other field receives {@code null}. Declare {@code notNull()} on
     * the fields passed to primitive parameters, and only on them: a boxed parameter
     * declared with {@code notNull()} receives {@code 0} instead of {@code null},
     * and a primitive parameter not declared with {@code notNull()} receives
     * {@code null}, which fails when the constructor unboxes it.
     *
     * @param constructor the function that creates the value object from the model
     *                    field values
     * @return a value object read model for the entity class
     */
    public ValueObjectReadRecordModelType<T> valueObjectType(Function<Object[], T> constructor) {
        return ValueObjectReadRecordModelType.readModel(entityClass, constructor);
    }

    /**
     * Creates a read model that fills an instance created by {@code beanFactory}
     * using setters.
     *
     * Setters are {@link java.util.function.BiConsumer}, so a primitive value is
     * boxed once per field and row. This keeps nullable and primitive columns
     * uniform when reading; the write model avoids the boxing because its accessors
     * are declared with primitive functional interfaces.
     *
     * @param beanFactory the factory of the instance filled for each row
     * @return a bean read model for the entity class
     */
    public BeanReadRecordModelType<T> beanType(Supplier<T> beanFactory) {
        return BeanReadRecordModelType.readModel(entityClass, beanFactory);
    }

}
