package com.filterroute.model;

import java.io.Serializable;
import java.util.Map;

/**
 * Output record for the single `matches` topic. customer_id + rule_id + log_id
 * are what the downstream delivery service keys off of to route to the right
 * subscriber and what the customer uses to dedupe (delivery is at-least-once).
 */
public class Match implements Serializable {

    private String customerId;
    private String ruleId;
    private String logId;
    private Map<String, Object> event;

    public Match() {
    }

    public Match(String customerId, String ruleId, String logId, Map<String, Object> event) {
        this.customerId = customerId;
        this.ruleId = ruleId;
        this.logId = logId;
        this.event = event;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public String getRuleId() {
        return ruleId;
    }

    public void setRuleId(String ruleId) {
        this.ruleId = ruleId;
    }

    public String getLogId() {
        return logId;
    }

    public void setLogId(String logId) {
        this.logId = logId;
    }

    public Map<String, Object> getEvent() {
        return event;
    }

    public void setEvent(Map<String, Object> event) {
        this.event = event;
    }
}
