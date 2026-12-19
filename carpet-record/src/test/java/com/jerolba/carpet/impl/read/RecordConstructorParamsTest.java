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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import com.jerolba.carpet.impl.read.converter.PrimitiveSink;

class RecordConstructorParamsTest {

    record AllKinds(String name, int i, long l, double d, float f, boolean b, short s, byte by,
            Integer boxed, List<String> list, int i2, double d2) {
    }

    record Empty() {
    }

    record Twin(long id, String name) {
    }

    record Validated(int value) {
        Validated {
            if (value < 0) {
                throw new IllegalArgumentException("negative");
            }
        }
    }

    private static class PrivateRecordHolder {
        private record Hidden(long id, String name) {
        }
    }

    @Nested
    class SharedByRecordClass {

        @Test
        void instancesOfTheSameRecordClassDoNotShareValues() {
            var first = new RecordConstructorParams(AllKinds.class);
            var second = new RecordConstructorParams(AllKinds.class);
            first.resetParams();
            second.resetParams();

            first.set(0, "first");
            first.set(1, 1);
            first.set(3, 1.5);
            second.set(0, "second");
            second.set(1, 2);
            second.set(5, true);

            assertEquals(new AllKinds("first", 1, 0L, 1.5, 0.0F, false, (short) 0, (byte) 0, null, null, 0, 0.0),
                    first.create());
            assertEquals(new AllKinds("second", 2, 0L, 0.0, 0.0F, true, (short) 0, (byte) 0, null, null, 0, 0.0),
                    second.create());
        }

        @Test
        void recordClassesWithTheSameComponentsAreBuiltByTheirOwnConstructor() {
            var hidden = new RecordConstructorParams(PrivateRecordHolder.Hidden.class);
            var twin = new RecordConstructorParams(Twin.class);
            hidden.set(0, 1L);
            hidden.set(1, "hidden");
            twin.set(0, 2L);
            twin.set(1, "twin");

            assertEquals(new PrivateRecordHolder.Hidden(1L, "hidden"), hidden.create());
            assertEquals(new Twin(2L, "twin"), twin.create());
        }
    }

    @Nested
    class PrimitiveSinks {

        @Test
        void primitiveComponentsReceiveUnboxedValues() {
            var params = new RecordConstructorParams(AllKinds.class);
            params.resetParams();
            params.consumer(0).accept("foo");
            ((PrimitiveSink.OfInt) params.consumer(1)).accept(1);
            ((PrimitiveSink.OfLong) params.consumer(2)).accept(2L);
            ((PrimitiveSink.OfDouble) params.consumer(3)).accept(3.5);
            ((PrimitiveSink.OfFloat) params.consumer(4)).accept(4.5F);
            ((PrimitiveSink.OfBoolean) params.consumer(5)).accept(true);
            ((PrimitiveSink.OfShort) params.consumer(6)).accept((short) -6);
            ((PrimitiveSink.OfByte) params.consumer(7)).accept((byte) -7);
            params.consumer(8).accept(8);
            params.consumer(9).accept(List.of("a"));
            ((PrimitiveSink.OfInt) params.consumer(10)).accept(10);
            ((PrimitiveSink.OfDouble) params.consumer(11)).accept(11.5);

            assertEquals(new AllKinds("foo", 1, 2L, 3.5, 4.5F, true, (short) -6, (byte) -7, 8, List.of("a"), 10, 11.5),
                    params.create());
        }

        @Test
        void referenceComponentsAreNotPrimitiveSinks() {
            var params = new RecordConstructorParams(AllKinds.class);
            assertEquals(false, params.consumer(0) instanceof PrimitiveSink.OfInt);
            assertEquals(false, params.consumer(8) instanceof PrimitiveSink.OfInt);
        }

        @Test
        void primitiveComponentsAcceptBoxedValues() {
            var params = new RecordConstructorParams(AllKinds.class);
            params.resetParams();
            params.consumer(1).accept(1);
            params.consumer(2).accept(2L);
            params.consumer(3).accept(3.5);
            params.consumer(4).accept(4.5F);
            params.consumer(5).accept(true);
            params.consumer(6).accept((short) 6);
            params.consumer(7).accept((byte) 7);
            params.set(10, 10);
            params.set(11, 11.5);

            assertEquals(new AllKinds(null, 1, 2L, 3.5, 4.5F, true, (short) 6, (byte) 7, null, null, 10, 11.5),
                    params.create());
        }

    }

    @Test
    void resetRestoresNullsAndZeros() {
        var params = new RecordConstructorParams(AllKinds.class);
        params.resetParams();
        params.set(0, "foo");
        params.set(1, 1);
        params.set(2, 2L);
        params.set(3, 3.0);
        params.set(4, 4.0F);
        params.set(5, true);
        params.set(6, (short) 6);
        params.set(7, (byte) 7);
        params.set(8, 8);
        params.create();

        params.resetParams();
        assertEquals(new AllKinds(null, 0, 0L, 0.0, 0.0F, false, (short) 0, (byte) 0, null, null, 0, 0.0),
                params.create());
    }

    @Test
    void getReturnsCurrentValue() {
        var params = new RecordConstructorParams(AllKinds.class);
        params.resetParams();
        assertNull(params.get(9));
        params.set(9, List.of("a"));
        params.set(2, 5L);
        assertEquals(List.of("a"), params.get(9));
        assertEquals(5L, params.get(2));
    }

    @Test
    void recordWithoutComponents() {
        var params = new RecordConstructorParams(Empty.class);
        params.resetParams();
        assertEquals(new Empty(), params.create());
    }

    @Test
    void privateRecord() {
        var params = new RecordConstructorParams(PrivateRecordHolder.Hidden.class);
        params.resetParams();
        ((PrimitiveSink.OfLong) params.consumer(0)).accept(1L);
        params.consumer(1).accept("one");
        assertEquals(new PrivateRecordHolder.Hidden(1L, "one"), params.create());
    }

    @Test
    void constructorExceptionIsWrapped() {
        var params = new RecordConstructorParams(Validated.class);
        params.resetParams();
        params.set(0, -1);
        var exception = assertThrows(IllegalStateException.class, params::create);
        assertEquals("Error creating an instance of " + Validated.class.getName()
                + ": java.lang.IllegalArgumentException: negative", exception.getMessage());
        assertInstanceOf(IllegalArgumentException.class, exception.getCause());
    }

}
