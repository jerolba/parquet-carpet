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

import static com.jerolba.carpet.impl.read.ReadRecordModelGroupConverter.createGroupConverter;

import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.conf.HadoopParquetConfiguration;
import org.apache.parquet.conf.ParquetConfiguration;
import org.apache.parquet.hadoop.api.InitContext;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.io.api.GroupConverter;
import org.apache.parquet.io.api.RecordMaterializer;
import org.apache.parquet.schema.MessageType;

import com.jerolba.carpet.ReadModelFactory;
import com.jerolba.carpet.ReadModelFactory.ReadConfigurationContext;
import com.jerolba.carpet.RecordTypeConversionException;
import com.jerolba.carpet.model.ReadRecordModelType;

class ReadRecordModelReadSupport<T> extends ReadSupport<T> {

    private final Class<T> readClass;
    private final ReadModelFactory<T> readModelFactory;
    private final CarpetReadConfiguration carpetConfiguration;
    private ReadRecordModelType<T> model;

    public ReadRecordModelReadSupport(Class<T> readClass, ReadModelFactory<T> readModelFactory,
            CarpetReadConfiguration carpetConfiguration) {
        this.readClass = readClass;
        this.readModelFactory = readModelFactory;
        this.carpetConfiguration = carpetConfiguration;
    }

    @Override
    public RecordMaterializer<T> prepareForRead(Configuration configuration,
            Map<String, String> keyValueMetaData, MessageType fileSchema, ReadContext readContext) {
        return prepareForRead(new HadoopParquetConfiguration(configuration), keyValueMetaData, fileSchema,
                readContext);
    }

    @Override
    public RecordMaterializer<T> prepareForRead(ParquetConfiguration configuration,
            Map<String, String> keyValueMetaData, MessageType fileSchema, ReadContext readContext) {
        // init() and prepareForRead() are not guaranteed to run in the same instance
        // (Hadoop's ParquetInputFormat initializes one in the client and reads with
        // another), so the model is created again when init() has not stored it.
        ReadRecordModelType<T> readModel = model != null ? model : createModel(fileSchema, configuration);
        return new ReadRecordModelMaterializer<>(readModel, readContext.getRequestedSchema());
    }

    @Override
    public ReadContext init(InitContext initContext) {
        MessageType schema = initContext.getFileSchema();
        model = createModel(schema, initContext.getParquetConfiguration());
        var validation = new SchemaValidation(carpetConfiguration.isFailOnMissingColumn(),
                carpetConfiguration.isFailNarrowingPrimitiveConversion(),
                carpetConfiguration.isFailOnNullForPrimitives());

        ReadRecordModelSchemaFilter schemaFilter = new ReadRecordModelSchemaFilter(validation);
        MessageType projection = schemaFilter.project(model, schema);
        Map<String, String> metadata = new LinkedHashMap<>();
        return new ReadContext(projection, metadata);
    }

    private ReadRecordModelType<T> createModel(MessageType schema, ParquetConfiguration parquetConfiguration) {
        var readConfigurationContext = new ReadConfigurationContext(carpetConfiguration, parquetConfiguration);
        ReadRecordModelType<T> created = readModelFactory.create(readClass, schema, readConfigurationContext);
        validateModel(created);
        return created;
    }

    private void validateModel(ReadRecordModelType<T> candidate) {
        if (candidate == null) {
            throw new RecordTypeConversionException(
                    "Read model factory returned null for " + readClass.getName());
        }
        Class<?> modelClass = candidate.getClassType();
        if (modelClass == null) {
            throw new RecordTypeConversionException(
                    "Read model for " + readClass.getName() + " does not define its target class");
        }
        if (!readClass.isAssignableFrom(modelClass)) {
            throw new RecordTypeConversionException("Read model for " + readClass.getName()
                    + " creates instances of " + modelClass.getName());
        }
        ReadRecordModelValidation.validate(candidate);
    }

    private static class ReadRecordModelMaterializer<T> extends RecordMaterializer<T> {

        private final GroupConverter root;
        private T value;

        public ReadRecordModelMaterializer(ReadRecordModelType<T> readModel, MessageType requestedSchema) {
            this.root = createGroupConverter(requestedSchema, readModel, record -> this.value = (T) record);
        }

        @Override
        public T getCurrentRecord() {
            return value;
        }

        @Override
        public GroupConverter getRootConverter() {
            return root;
        }

    }
}