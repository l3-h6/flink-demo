package com.myorg.mongo2doris.sink;

import java.util.Properties;

import org.apache.doris.flink.cfg.DorisExecutionOptions;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.cfg.DorisReadOptions;
import org.apache.doris.flink.sink.DorisSink;
import org.apache.flink.streaming.api.datastream.DataStream;

/**
 * Factory for building Doris sink with production-safe defaults.
 */
public class DorisSinkFactory {

    /**
     * Attaches a Doris sink to the provided DataStream<String>.
     */
    public static void attach(
            DataStream<String> stream,
            String feNodes,
            String dbName,
            String tableName,
            String user,
            String password
    ) {

        DorisOptions dorisOptions = DorisOptions.builder()
                .setFenodes(feNodes)
                .setTableIdentifier(dbName + "." + tableName)
                .setUsername(user)
                .setPassword(password)
                .build();

        Properties streamLoadProps = new Properties();
        streamLoadProps.setProperty("format", "json");
        streamLoadProps.setProperty("read_json_by_line", "true");
        // Optional: set 'merge_type' to 'MERGE' for unique-key upsert tables
        streamLoadProps.setProperty("merge_type", "MERGE");

        DorisExecutionOptions execOptions = DorisExecutionOptions.builder()
                .setLabelPrefix("flink-mongo2doris")
                .setBatchSize(1024)
                .setMaxRetries(3)
                .setMaxInFlightRequests(8)
                .setStreamLoadProp(streamLoadProps)
                .build();

        stream.addSink(
                DorisSink.sink(dorisOptions, execOptions, DorisReadOptions.builder().build())
        ).name("doris-stream-sink");
    }
}
