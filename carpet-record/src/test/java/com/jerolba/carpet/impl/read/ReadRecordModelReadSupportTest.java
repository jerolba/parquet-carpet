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

import static com.jerolba.carpet.model.FieldTypes.STRING;
import static com.jerolba.carpet.model.FieldTypes.canonicalConstructor;
import static com.jerolba.carpet.model.FieldTypes.readRecordModel;
import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.conf.HadoopParquetConfiguration;
import org.apache.parquet.conf.ParquetConfiguration;
import org.apache.parquet.hadoop.api.InitContext;
import org.apache.parquet.hadoop.api.ReadSupport.ReadContext;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.io.api.GroupConverter;
import org.apache.parquet.io.api.RecordMaterializer;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

import com.jerolba.carpet.FieldMatchingStrategy;
import com.jerolba.carpet.ReadModelFactory;
import com.jerolba.carpet.RecordTypeConversionException;

class ReadRecordModelReadSupportTest {

    record Person(String name) {
    }

    private final MessageType fileSchema = new MessageType("foo", Types.primitive(PrimitiveTypeName.BINARY, OPTIONAL)
            .as(stringType()).named("name"));
    private final ParquetConfiguration parquetConfiguration = new HadoopParquetConfiguration(new Configuration());
    private final CarpetReadConfiguration carpetConfiguration = new CarpetReadConfiguration(true, false, false,
            FieldMatchingStrategy.FIELD_NAME);

    private final AtomicInteger factoryCalls = new AtomicInteger();
    private final ReadModelFactory<Person> factory = (readClass, schema, context) -> {
        factoryCalls.incrementAndGet();
        return readRecordModel(Person.class)
                .valueObjectType(canonicalConstructor(Person.class))
                .withField("name", STRING);
    };

    private ReadRecordModelReadSupport<Person> newReadSupport(ReadModelFactory<Person> modelFactory) {
        return new ReadRecordModelReadSupport<>(Person.class, modelFactory, carpetConfiguration);
    }

    private ReadContext init(ReadRecordModelReadSupport<Person> readSupport) {
        return readSupport.init(new InitContext(parquetConfiguration, Map.of(), fileSchema));
    }

    private Person materialize(RecordMaterializer<Person> materializer, String name) {
        GroupConverter root = materializer.getRootConverter();
        root.start();
        root.getConverter(0).asPrimitiveConverter().addBinary(Binary.fromString(name));
        root.end();
        return materializer.getCurrentRecord();
    }

    @Test
    void sameInstanceReusesTheModelCreatedInInit() {
        var readSupport = newReadSupport(factory);
        ReadContext readContext = init(readSupport);

        var materializer = readSupport.prepareForRead(parquetConfiguration, Map.of(), fileSchema, readContext);

        assertEquals(new Person("foo"), materialize(materializer, "foo"));
        assertEquals(1, factoryCalls.get());
    }

    @Test
    void prepareForReadInAnotherInstanceThanInit() {
        ReadContext readContext = init(newReadSupport(factory));

        var otherInstance = newReadSupport(factory);
        var materializer = otherInstance.prepareForRead(parquetConfiguration, Map.of(), fileSchema, readContext);

        assertEquals(new Person("foo"), materialize(materializer, "foo"));
        assertEquals(2, factoryCalls.get());
    }

    @Test
    @SuppressWarnings("deprecation")
    void hadoopConfigurationInAnotherInstanceThanInit() {
        ReadContext readContext = init(newReadSupport(factory));

        var otherInstance = newReadSupport(factory);
        var materializer = otherInstance.prepareForRead(new Configuration(), Map.of(), fileSchema, readContext);

        assertEquals(new Person("bar"), materialize(materializer, "bar"));
    }

    @Test
    void modelCreatedInPrepareForReadIsValidated() {
        ReadContext readContext = init(newReadSupport(factory));

        var otherInstance = newReadSupport((readClass, schema, context) -> null);
        var exception = assertThrows(RecordTypeConversionException.class,
                () -> otherInstance.prepareForRead(parquetConfiguration, Map.of(), fileSchema, readContext));
        assertEquals("Read model factory returned null for " + Person.class.getName(), exception.getMessage());
    }

    @Test
    void factoryReceivesTheConfigurationOfPrepareForRead() {
        ReadContext readContext = init(newReadSupport(factory));

        var received = new AtomicReference<ParquetConfiguration>();
        ReadModelFactory<Person> capturing = (readClass, schema, context) -> {
            received.set(context.parquetConfiguration());
            return factory.create(readClass, schema, context);
        };
        newReadSupport(capturing).prepareForRead(parquetConfiguration, Map.of(), fileSchema, readContext);

        assertEquals(parquetConfiguration, received.get());
    }
}
