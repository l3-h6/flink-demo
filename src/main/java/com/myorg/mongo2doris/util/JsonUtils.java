package com.myorg.mongo2doris.util;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class JsonUtils {
    private static final ObjectMapper M = new ObjectMapper();

    public static String extractDorisJson(String debeziumJson) throws Exception {
        JsonNode root = M.readTree(debeziumJson);
        JsonNode payload = root.path("payload");
        String op = payload.path("op").asText();
        JsonNode after = payload.path("after");
        JsonNode before = payload.path("before");

        // for inserts/updates use 'after', for deletes use 'before' or send is_deleted flag
        JsonNode row = ("c".equals(op) || "r".equals(op) || "u".equals(op)) ? after : before;

        // enrich with op metadata
        ((com.fasterxml.jackson.databind.node.ObjectNode) row).put("_op", op);
        return M.writeValueAsString(row);
    }
}
