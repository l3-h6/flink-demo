package com.myorg.mongo2doris.model;

import java.io.Serializable;
import java.util.Map;

/**
 * Represents a simplified CDC event from MongoDB Change Streams / Debezium.
 */
public class ChangeEvent implements Serializable {
    private String operation;           // c, u, d, r
    private Map<String, Object> data;   // after-image (insert/update) or before-image (delete)
    private String documentKey;         // optional _id string

    public ChangeEvent() {}

    public ChangeEvent(String operation, Map<String, Object> data, String documentKey) {
        this.operation = operation;
        this.data = data;
        this.documentKey = documentKey;
    }

    public String getOperation() {
        return operation;
    }

    public void setOperation(String operation) {
        this.operation = operation;
    }

    public Map<String, Object> getData() {
        return data;
    }

    public void setData(Map<String, Object> data) {
        this.data = data;
    }

    public String getDocumentKey() {
        return documentKey;
    }

    public void setDocumentKey(String documentKey) {
        this.documentKey = documentKey;
    }

    @Override
    public String toString() {
        return "ChangeEvent{" +
                "operation='" + operation + '\'' +
                ", documentKey='" + documentKey + '\'' +
                ", data=" + data +
                '}';
    }
}
