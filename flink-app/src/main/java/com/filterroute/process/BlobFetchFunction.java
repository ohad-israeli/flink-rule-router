package com.filterroute.process;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.filterroute.azure.BlobContentFetcher;
import com.filterroute.model.RawEvent;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;

/**
 * Consumes a blob URI from the notification topic, fetches the blob's content
 * directly from Azure, and parses it into a RawEvent.
 *
 * Async (RichAsyncFunction, wired via AsyncDataStream.unorderedWait in
 * FilterRouteJob), not a plain map - see BlobContentFetcher's class doc for
 * why a synchronous fetch-per-record can't hit the throughput requirement.
 * "Unordered" is deliberate too: nothing downstream needs strict ordering
 * across independent events (see the root README's open question on output
 * ordering), so letting fast fetches complete before slow ones maximizes
 * throughput rather than head-of-line blocking behind whichever request is
 * slowest.
 *
 * ASSUMPTION (see the root README, open question #1): customer_id and log_id are
 * top-level fields in the event payload, not encoded in the blob's filename.
 * If production needs filename-based extraction instead, only this class
 * changes - everything downstream is already keyed on the extracted
 * customerId, not on how it was obtained.
 */
public class BlobFetchFunction extends RichAsyncFunction<String, RawEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(BlobFetchFunction.class);

    private final String azureConnectionString;
    private final String customerIdField;
    private final String logIdField;

    private transient BlobContentFetcher fetcher;
    private transient ObjectMapper objectMapper;

    public BlobFetchFunction(String azureConnectionString, String customerIdField, String logIdField) {
        this.azureConnectionString = azureConnectionString;
        this.customerIdField = customerIdField;
        this.logIdField = logIdField;
    }

    @Override
    public void open(Configuration parameters) {
        this.fetcher = new BlobContentFetcher(azureConnectionString);
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public void asyncInvoke(String blobUri, ResultFuture<RawEvent> resultFuture) {
        fetcher.fetchAsync(blobUri).subscribe(
                content -> resultFuture.complete(toEvent(blobUri, content)),
                error -> {
                    LOG.warn("Dropping blob {} - fetch failed: {}", blobUri, error.toString());
                    resultFuture.complete(Collections.emptyList());
                });
    }

    @Override
    public void timeout(String blobUri, ResultFuture<RawEvent> resultFuture) {
        LOG.warn("Dropping blob {} - fetch timed out", blobUri);
        resultFuture.complete(Collections.emptyList());
    }

    private Collection<RawEvent> toEvent(String blobUri, String content) {
        try {
            @SuppressWarnings("unchecked")
            Map<String, Object> fields = objectMapper.readValue(content, Map.class);

            Object customerId = fields.get(customerIdField);
            if (customerId == null) {
                LOG.warn("Dropping blob {} - missing {} field", blobUri, customerIdField);
                return Collections.emptyList();
            }
            Object logId = fields.get(logIdField);
            return Collections.singletonList(
                    new RawEvent(String.valueOf(customerId), logId == null ? null : String.valueOf(logId), fields));
        } catch (Exception e) {
            LOG.warn("Dropping blob {} - parse failed: {}", blobUri, e.toString());
            return Collections.emptyList();
        }
    }
}
