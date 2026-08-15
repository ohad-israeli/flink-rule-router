package com.filterroute.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.filterroute.model.RuleUpdate;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

/**
 * Reads the filter-control topic. Real production would likely have the
 * predicate compiler (outside this job - see the root README) publish this exact
 * JSON shape; for the local POC a small producer script can publish it
 * directly against this schema.
 */
public class RuleUpdateDeserializationSchema implements DeserializationSchema<RuleUpdate> {

    private transient ObjectMapper objectMapper;

    private ObjectMapper mapper() {
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }
        return objectMapper;
    }

    @Override
    public RuleUpdate deserialize(byte[] message) throws java.io.IOException {
        return mapper().readValue(message, RuleUpdate.class);
    }

    @Override
    public boolean isEndOfStream(RuleUpdate nextElement) {
        return false;
    }

    @Override
    public TypeInformation<RuleUpdate> getProducedType() {
        return TypeInformation.of(RuleUpdate.class);
    }
}
