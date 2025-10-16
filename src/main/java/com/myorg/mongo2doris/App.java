package com.myorg.mongo2doris;

import com.myorg.mongo2doris.source.MongoSourceFactory;
import com.myorg.mongo2doris.sink.DorisSinkFactory;
import com.myorg.mongo2doris.util.JsonUtils;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Main entrypoint for MongoDB -> Doris real-time CDC job using Apache Flink.
 */
public class App {

    public static void main(String[] args) throws Exception {
        // ------------------------------
        // 1. Setup Flink environment
        // ------------------------------
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Enable checkpointing every 30s for exactly-once processing
        env.enableCheckpointing(30_000L, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(10_000L);
        env.getCheckpointConfig().setCheckpointTimeout(10 * 60_000L);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);

        // Recommended production settings
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 10_000L));
        env.setParallelism(4);

        // ------------------------------
        // 2. Load environment variables
        // ------------------------------
        String mongoUri = System.getenv("MONGO_URI");         
        String mongoUser = System.getenv("MONGO_USER");
        String mongoPass = System.getenv("MONGO_PASS");
        String mongoDb = System.getenv("MONGO_DB");
        String mongoCollection = System.getenv("MONGO_COLLECTION");

        String dorisFe = System.getenv("DORIS_FE_HOSTS");    
        String dorisDb = System.getenv("DORIS_DB");
        String dorisTable = System.getenv("DORIS_TABLE");
        String dorisUser = System.getenv("DORIS_USER");
        String dorisPass = System.getenv("DORIS_PASS");

        // ------------------------------
        // 3. Create MongoDB CDC Source
        // ------------------------------
        DataStream<String> rawCdcStream = MongoSourceFactory.build(
                env,
                mongoUri,
                mongoUser,
                mongoPass,
                mongoDb,
                mongoCollection,
                true // perform snapshot + changes
        );

        // ------------------------------
        // 4. Transform Debezium JSON -> Doris JSON
        // ------------------------------
        DataStream<String> dorisJsonStream = rawCdcStream
                .map(JsonUtils::extractDorisJson)
                .name("json-transform")
                .uid("json-transform")
                .returns(String.class);

        // Optional: debug log each record in dev mode
        dorisJsonStream
                .assignTimestampsAndWatermarks(WatermarkStrategy.noWatermarks())
                .print()
                .name("debug-print");

        // ------------------------------
        // 5. Sink to Doris
        // ------------------------------
        DorisSinkFactory.attach(
                dorisJsonStream,
                dorisFe,
                dorisDb,
                dorisTable,
                dorisUser,
                dorisPass
        );

        // ------------------------------
        // 6. Execute Flink job
        // ------------------------------
        env.execute("MongoDB to Doris Real-time CDC Pipeline");
    }
}
