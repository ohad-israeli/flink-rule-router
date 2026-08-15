package com.filterroute.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.filterroute.model.Match;
import org.apache.flink.api.common.serialization.SerializationSchema;

public class MatchSerializationSchema implements SerializationSchema<Match> {

    private transient ObjectMapper objectMapper;

    private ObjectMapper mapper() {
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }
        return objectMapper;
    }

    @Override
    public byte[] serialize(Match match) {
        try {
            return mapper().writeValueAsBytes(match);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize Match for customer " + match.getCustomerId(), e);
        }
    }
}
