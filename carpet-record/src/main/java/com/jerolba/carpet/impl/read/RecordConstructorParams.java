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

import static com.jerolba.carpet.impl.read.ReadReflection.findConstructor;
import static java.lang.invoke.MethodType.methodType;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Constructor;
import java.util.Arrays;
import java.util.function.Consumer;

import com.jerolba.carpet.impl.read.converter.PrimitiveSink;

/**
 * Accumulates the values of the current row of a record and builds the record
 * with them, without boxing the primitive components.
 *
 * Every component gets a slot in an array of its own kind: {@code int},
 * {@code short} and {@code byte} share an {@code int[]}, {@code long},
 * {@code double}, {@code float} and {@code boolean} have their own arrays, and
 * any other type goes to an {@code Object[]}. The arrays are allocated once and
 * reused for every row.
 *
 * The consumer of a primitive component also implements the matching
 * {@link PrimitiveSink}, so its converter writes the raw value in the slot.
 *
 * The record is built by a single method handle that reads each argument from
 * its slot and calls the canonical constructor, so no intermediate
 * {@code Object[]} with boxed values is needed.
 *
 * The slot of each component and the method handle depend only on the record
 * class, so they are computed once per class and shared by every reader. A new
 * reader then reuses the code that the JIT already compiled for the handle.
 */
final class RecordConstructorParams implements ConstructorParams {

    private static final int REF = 0;
    private static final int INT = 1;
    private static final int LONG = 2;
    private static final int DOUBLE = 3;
    private static final int FLOAT = 4;
    private static final int BOOLEAN = 5;

    private static final Class<?>[] ARRAY_TYPES = { Object[].class, int[].class, long[].class,
            double[].class, float[].class, boolean[].class };

    private static final MethodType FACTORY_TYPE = methodType(Object.class, Object[].class, int[].class,
            long[].class, double[].class, float[].class, boolean[].class);

    private static final ClassValue<Layout> LAYOUTS = new ClassValue<>() {
        @Override
        protected Layout computeValue(Class<?> recordClass) {
            return Layout.of(recordClass);
        }
    };

    private final Class<?> recordClass;
    private final int[] kinds;
    private final int[] slots;

    private final Object[] refs;
    private final int[] ints;
    private final long[] longs;
    private final double[] doubles;
    private final float[] floats;
    private final boolean[] booleans;

    private final MethodHandle factory;

    RecordConstructorParams(Class<?> recordClass) {
        this.recordClass = recordClass;
        Layout layout = LAYOUTS.get(recordClass);
        this.kinds = layout.kinds;
        this.slots = layout.slots;
        int[] counts = layout.counts;
        this.refs = new Object[counts[REF]];
        this.ints = new int[counts[INT]];
        this.longs = new long[counts[LONG]];
        this.doubles = new double[counts[DOUBLE]];
        this.floats = new float[counts[FLOAT]];
        this.booleans = new boolean[counts[BOOLEAN]];
        this.factory = layout.factory;
    }

    /**
     * Returns the consumer that writes the value of a component. For primitive
     * components it also implements the {@link PrimitiveSink} of its type.
     */
    @Override
    public Consumer<Object> consumer(int idx) {
        int slot = slots[idx];
        return switch (kinds[idx]) {
        case INT -> new IntSlot(slot);
        case LONG -> new LongSlot(slot);
        case DOUBLE -> new DoubleSlot(slot);
        case FLOAT -> new FloatSlot(slot);
        case BOOLEAN -> new BooleanSlot(slot);
        default -> value -> refs[slot] = value;
        };
    }

    @Override
    public void set(int idx, Object value) {
        int slot = slots[idx];
        switch (kinds[idx]) {
        case INT -> ints[slot] = ((Number) value).intValue();
        case LONG -> longs[slot] = ((Number) value).longValue();
        case DOUBLE -> doubles[slot] = ((Number) value).doubleValue();
        case FLOAT -> floats[slot] = ((Number) value).floatValue();
        case BOOLEAN -> booleans[slot] = (Boolean) value;
        default -> refs[slot] = value;
        }
    }

    @Override
    public Object get(int idx) {
        int slot = slots[idx];
        return switch (kinds[idx]) {
        case INT -> ints[slot];
        case LONG -> longs[slot];
        case DOUBLE -> doubles[slot];
        case FLOAT -> floats[slot];
        case BOOLEAN -> booleans[slot];
        default -> refs[slot];
        };
    }

    /**
     * Restores the values of a missing column: null, or zero for primitives.
     */
    @Override
    public void resetParams() {
        Arrays.fill(refs, null);
        Arrays.fill(ints, 0);
        Arrays.fill(longs, 0L);
        Arrays.fill(doubles, 0.0);
        Arrays.fill(floats, 0.0F);
        Arrays.fill(booleans, false);
    }

    @Override
    public Object create() {
        try {
            return (Object) factory.invokeExact(refs, ints, longs, doubles, floats, booleans);
        } catch (Error e) {
            throw e;
        } catch (Throwable e) {
            // The record constructor failed, for example validating its arguments
            throw new IllegalStateException("Error creating an instance of " + recordClass.getName() + ": " + e, e);
        }
    }

    private static int kindOf(Class<?> type) {
        if (type == int.class || type == short.class || type == byte.class) {
            return INT;
        } else if (type == long.class) {
            return LONG;
        } else if (type == double.class) {
            return DOUBLE;
        } else if (type == float.class) {
            return FLOAT;
        } else if (type == boolean.class) {
            return BOOLEAN;
        }
        return REF;
    }

    /**
     * Where each component of a record class is stored and how the record is
     * built from there. It keeps no value of a row, so it is shared by every
     * instance of the same record class. The arrays must not be modified.
     */
    private static final class Layout {

        private final int[] kinds;
        private final int[] slots;
        private final int[] counts;
        private final MethodHandle factory;

        private Layout(int[] kinds, int[] slots, int[] counts, MethodHandle factory) {
            this.kinds = kinds;
            this.slots = slots;
            this.counts = counts;
            this.factory = factory;
        }

        static Layout of(Class<?> recordClass) {
            Constructor<?> constructor = findConstructor(recordClass);
            Class<?>[] types = constructor.getParameterTypes();
            int[] kinds = new int[types.length];
            int[] slots = new int[types.length];
            int[] counts = new int[ARRAY_TYPES.length];
            for (int i = 0; i < types.length; i++) {
                kinds[i] = kindOf(types[i]);
                slots[i] = counts[kinds[i]]++;
            }
            return new Layout(kinds, slots, counts, buildFactory(constructor, types, kinds, slots));
        }
    }

    /**
     * Builds {@code (Object[], int[], long[], double[], float[], boolean[]) -> record}
     * from the canonical constructor, feeding each parameter from its slot.
     */
    private static MethodHandle buildFactory(Constructor<?> constructor, Class<?>[] types, int[] kinds,
            int[] slots) {
        MethodHandle ctor;
        try {
            // findConstructor already made the constructor accessible
            ctor = MethodHandles.lookup().unreflectConstructor(constructor);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(
                    "Can not create an instance of " + constructor.getDeclaringClass().getName(), e);
        }
        ctor = ctor.asType(ctor.type().changeReturnType(Object.class));
        MethodHandle[] getters = new MethodHandle[types.length];
        for (int i = 0; i < types.length; i++) {
            Class<?> arrayType = ARRAY_TYPES[kinds[i]];
            MethodHandle getter = MethodHandles.insertArguments(
                    MethodHandles.arrayElementGetter(arrayType), 1, slots[i]);
            // Casts Object to the reference type, and int to short or byte
            getters[i] = MethodHandles.explicitCastArguments(getter, methodType(types[i], arrayType));
        }
        MethodHandle fromArrays = MethodHandles.filterArguments(ctor, 0, getters);
        return MethodHandles.permuteArguments(fromArrays, FACTORY_TYPE, kinds);
    }

    private final class IntSlot implements Consumer<Object>, PrimitiveSink.OfInt, PrimitiveSink.OfShort,
            PrimitiveSink.OfByte {

        private final int slot;

        IntSlot(int slot) {
            this.slot = slot;
        }

        @Override
        public void accept(int value) {
            ints[slot] = value;
        }

        @Override
        public void accept(short value) {
            ints[slot] = value;
        }

        @Override
        public void accept(byte value) {
            ints[slot] = value;
        }

        @Override
        public void accept(Object value) {
            ints[slot] = ((Number) value).intValue();
        }
    }

    private final class LongSlot implements Consumer<Object>, PrimitiveSink.OfLong {

        private final int slot;

        LongSlot(int slot) {
            this.slot = slot;
        }

        @Override
        public void accept(long value) {
            longs[slot] = value;
        }

        @Override
        public void accept(Object value) {
            longs[slot] = ((Number) value).longValue();
        }
    }

    private final class DoubleSlot implements Consumer<Object>, PrimitiveSink.OfDouble {

        private final int slot;

        DoubleSlot(int slot) {
            this.slot = slot;
        }

        @Override
        public void accept(double value) {
            doubles[slot] = value;
        }

        @Override
        public void accept(Object value) {
            doubles[slot] = ((Number) value).doubleValue();
        }
    }

    private final class FloatSlot implements Consumer<Object>, PrimitiveSink.OfFloat {

        private final int slot;

        FloatSlot(int slot) {
            this.slot = slot;
        }

        @Override
        public void accept(float value) {
            floats[slot] = value;
        }

        @Override
        public void accept(Object value) {
            floats[slot] = ((Number) value).floatValue();
        }
    }

    private final class BooleanSlot implements Consumer<Object>, PrimitiveSink.OfBoolean {

        private final int slot;

        BooleanSlot(int slot) {
            this.slot = slot;
        }

        @Override
        public void accept(boolean value) {
            booleans[slot] = value;
        }

        @Override
        public void accept(Object value) {
            booleans[slot] = (Boolean) value;
        }
    }

}
