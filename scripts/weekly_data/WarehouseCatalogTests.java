// SPDX-License-Identifier: Apache-2.0
import java.net.URI;
import java.util.Map;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.RESTCompatibilityKitCatalogTests;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.S3TablesException;
import software.amazon.s3tables.iceberg.S3TablesCatalog;

/** Use the upstream RCK assertions with locations in the disposable warehouse. */
public class WarehouseCatalogTests extends RESTCompatibilityKitCatalogTests {
    @Override
    protected String baseTableLocation(TableIdentifier id) {
        return "s3://" + System.getProperty("warehouse") + "/" + id.namespace() + "/" + id.name();
    }

    // The AWS plug-in uses the native S3 Tables API, independently of Iceberg REST.
    public static void main(String[] args) throws Exception {
        try (var client = S3TablesClient.builder().endpointOverride(URI.create(args[0])).build();
             var catalog = new S3TablesCatalog()) {
            var bucket = client.getTableBucket(b -> b.tableBucketARN(args[1]));
            if (!args[1].equals(bucket.arn())) {
                throw new AssertionError("GetTableBucket returned the wrong warehouse");
            }
            catalog.initialize("rustfs", Map.of("warehouse", args[1]), client);
            try {
                if (!catalog.listNamespaces().isEmpty()) {
                    throw new AssertionError("Expected an empty warehouse");
                }
                System.out.println("supported");
            } catch (RuntimeException e) {
                // Only classify the observed ListNamespaces response after a successful
                // signed bucket lookup. Transport, setup and other errors fail the run.
                if (e.getCause() instanceof S3TablesException s3
                        && (s3.statusCode() == 400 || s3.statusCode() == 403)) {
                    System.out.println("incompatible-http-" + s3.statusCode());
                } else {
                    throw e;
                }
            }
        }
    }
}
