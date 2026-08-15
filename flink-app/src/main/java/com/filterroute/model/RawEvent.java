package com.filterroute.model;

import java.io.Serializable;
import java.util.Map;

/**
 * A parsed event fetched from Azure Blob Storage. {@code fields} holds the full
 * parsed JSON payload (customer_id/log_id included) so rule conditions can look
 * up any field without RawEvent needing to know the production schema up front.
 */
public class RawEvent implements Serializable {

    private String customerId;
    private String logId;
    private Map<String, Object> fields;

    public RawEvent() {
        // for Flink/Jackson (POJO serde) - fields populated via setters after construction
    }

    public RawEvent(String customerId, String logId, Map<String, Object> fields) {
        this.customerId = customerId;
        this.logId = logId;
        this.fields = fields;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public String getLogId() {
        return logId;
    }

    public void setLogId(String logId) {
        this.logId = logId;
    }

    public Map<String, Object> getFields() {
        return fields;
    }

    public void setFields(Map<String, Object> fields) {
        this.fields = fields;
    }

    @Override
    public String toString() {
        return "RawEvent{customerId=" + customerId + ", logId=" + logId + ", fields=" + fields + "}";
    }
}
