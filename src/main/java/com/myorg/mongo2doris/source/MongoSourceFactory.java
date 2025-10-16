package com.myorg.mongo2doris.source;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.mongodb.cdc.MongoDBSource;
import org.apache.flink.connector.mongodb.cdc.config.StartupOptions;
import org.apache.flink.connector.mongodb.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Factory for creating MongoDB CDC Source (Change Streams).
 * Reads from MongoDB Atlas or self-hosted replica set.
 */
public class MongoSourceFactory {

    /**
     * Builds and returns a DataStream<String> of Debezium-style CDC events.
     */
    public static DataStream<String> build(
            StreamExecutionEnvironment env,
            String hosts,
            String username,
            String password,
            String database,
            String collection,
            boolean snapshot
    ) {

        StartupOptions startup = snapshot
                ? StartupOptions.initial()
                : StartupOptions.latest();

        MongoDBSource<String> source = MongoDBSource.<String>builder()
                .hosts(hosts) // supports comma-separated or SRV-style depending on version
                .username(username)
                .password(password)
                .databaseList(database)
                .collectionList(database + "." + collection)
                .startupOptions(startup)
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        return env.fromSource(source, WatermarkStrategy.noWatermarks(), "mongo-cdc-source");
    }
}
