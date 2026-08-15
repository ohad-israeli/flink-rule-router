package com.filterroute.listing;

import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.models.BlobStorageException;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;

/**
 * Persists the listing watermark as a small blob instead of a local file.
 *
 * The original local-file checkpoint (still readable via BlobListingPublisher's
 * legacy --since-checkpoint-file flag, kept only for local/dry-run testing)
 * does not survive the connector running on a different machine/pod after a
 * restart - which in any real k8s deployment is the common case, not an edge
 * case. Storing the watermark in the same storage account it's tracking
 * fixes that: whichever instance runs next reads the same durable value,
 * regardless of where it's scheduled.
 */
public class BlobCheckpointStore {

    private final BlobClient checkpointBlob;

    public BlobCheckpointStore(BlobContainerClient checkpointContainer, String checkpointBlobName) {
        this.checkpointBlob = checkpointContainer.getBlobClient(checkpointBlobName);
    }

    public OffsetDateTime read() {
        if (!checkpointBlob.exists()) {
            return null;
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        checkpointBlob.downloadStream(out);
        String content = out.toString(StandardCharsets.UTF_8).trim();
        return content.isEmpty() ? null : OffsetDateTime.parse(content);
    }

    public void write(OffsetDateTime value) {
        byte[] bytes = value.toString().getBytes(StandardCharsets.UTF_8);
        try {
            checkpointBlob.upload(new java.io.ByteArrayInputStream(bytes), bytes.length, true);
        } catch (BlobStorageException e) {
            throw new RuntimeException("Failed to write checkpoint blob " + checkpointBlob.getBlobUrl(), e);
        }
    }
}
