package com.filterroute.azure;

import com.azure.core.http.HttpClient;
import com.azure.core.util.BinaryData;
import com.azure.storage.blob.BlobAsyncClient;
import com.azure.storage.blob.BlobClientBuilder;
import reactor.core.publisher.Mono;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.zip.GZIPInputStream;

/**
 * Fetches a single blob's content by URI - the counterpart to the listing
 * connector publishing only the URI (see the root README's "notification, not
 * content" decision).
 *
 * Non-blocking: uses Azure's reactive client (Mono), not the synchronous one.
 * A synchronous fetch-per-record blocks the calling thread for the network
 * round-trip to Azure (tens of ms each), which caps throughput at roughly
 * one-subtask / fetch-latency records/sec - nowhere near the 34,700-69,400
 * files/min requirement. Async I/O lets many fetches be in flight per subtask
 * at once instead of one at a time (see BlobFetchFunction, wired via
 * AsyncDataStream in FilterRouteJob).
 *
 * The underlying Netty HttpClient is built once and reused across fetches -
 * building a fresh one per call would spin up new event-loop/connection-pool
 * resources every time, which is the actual expensive part of client setup.
 */
public class BlobContentFetcher implements Serializable {

    private final String connectionString;
    private transient HttpClient httpClient;

    public BlobContentFetcher(String connectionString) {
        this.connectionString = connectionString;
    }

    private HttpClient httpClient() {
        if (httpClient == null) {
            httpClient = HttpClient.createDefault();
        }
        return httpClient;
    }

    public Mono<String> fetchAsync(String blobUri) {
        BlobAsyncClient client = new BlobClientBuilder()
                .connectionString(connectionString)
                .endpoint(blobUri)
                .httpClient(httpClient())
                .buildAsyncClient();

        return client.downloadContent()
                .map(BinaryData::toBytes)
                .map(bytes -> decompressIfNeeded(blobUri, bytes));
    }

    private static String decompressIfNeeded(String blobUri, byte[] raw) {
        if (!blobUri.endsWith(".gz")) {
            return new String(raw, StandardCharsets.UTF_8);
        }
        try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(raw));
             ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            gzip.transferTo(out);
            return out.toString(StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
