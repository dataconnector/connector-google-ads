package io.github.dataconnector.connector.googleads;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.ads.googleads.lib.GoogleAdsClient;
import com.google.ads.googleads.v21.services.GoogleAdsRow;
import com.google.ads.googleads.v21.services.GoogleAdsServiceClient;
import com.google.ads.googleads.v21.services.SearchGoogleAdsStreamRequest;
import com.google.ads.googleads.v21.services.SearchGoogleAdsStreamResponse;
import com.google.api.gax.rpc.ServerStream;
import com.google.auth.oauth2.UserCredentials;
import com.google.protobuf.util.JsonFormat;

import io.github.dataconnector.spi.DataSource;
import io.github.dataconnector.spi.DataStreamSource;
import io.github.dataconnector.spi.model.ConnectorContext;
import io.github.dataconnector.spi.model.ConnectorMetadata;
import io.github.dataconnector.spi.model.ConnectorResult;
import io.github.dataconnector.spi.stream.StreamCancellable;
import io.github.dataconnector.spi.stream.StreamObserver;

public class GoogleAdsConnector implements DataSource, DataStreamSource {

    private static final Logger logger = LoggerFactory.getLogger(GoogleAdsConnector.class);
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public String getType() {
        return "google-ads";
    }

    @Override
    public ConnectorMetadata getMetadata() {
        return ConnectorMetadata.builder()
                .name("Google Ads Connector")
                .description("Fetch reports from Google Ads using GAQL")
                .version("0.0.1")
                .author("Hai Pham Ngoc <ngochai285nd@gmail.com>")
                .build();
    }

    @Override
    public List<String> validateConfiguration(ConnectorContext context) {
        List<String> errors = new ArrayList<>();
        Map<String, Object> config = context.getConfiguration();

        if (config == null) {
            errors.add("Configuration is missing");
            return errors;
        }

        // Required fields for Authentication
        String[] requiredFields = {
                "client_id", "client_secret", "refresh_token", "developer_token", "customer_id", "query"
        };

        for (String field : requiredFields) {
            if (!config.containsKey(field) || config.get(field).toString().isBlank()) {
                errors.add("Missing required field: " + field);
            }
        }
        return errors;
    }

    @Override
    public ConnectorResult read(ConnectorContext context) throws Exception {
        long startTime = System.currentTimeMillis();

        // Init Client (GoogleAdsClient is a factory, not AutoCloseable)
        GoogleAdsClient googleAdsClient = createGoogleAdsClient(context);

        String customerId = context.getConfiguration("customer_id", String.class).orElseThrow();
        String query = context.getConfiguration("query", String.class).orElseThrow();

        // Execute Search (Use Stream search to get all data and put into List)
        List<Map<String, Object>> records = new ArrayList<>();

        // GoogleAdsServiceClient IS AutoCloseable, so we use try-with-resources here
        try (GoogleAdsServiceClient googleAdsService = googleAdsClient.getLatestVersion()
                .createGoogleAdsServiceClient()) {

            SearchGoogleAdsStreamRequest request = SearchGoogleAdsStreamRequest.newBuilder()
                    .setCustomerId(customerId)
                    .setQuery(query)
                    .build();

            ServerStream<SearchGoogleAdsStreamResponse> stream = googleAdsService.searchStreamCallable()
                    .call(request);

            for (SearchGoogleAdsStreamResponse response : stream) {
                for (GoogleAdsRow row : response.getResultsList()) {
                    records.add(convertRowToMap(row));
                }
            }
        }

        return ConnectorResult.builder()
                .success(true)
                .message("Fetched " + records.size() + " rows from Google Ads")
                .recordsProcessed(records.size())
                .records(records)
                .executionTimeMillis(System.currentTimeMillis() - startTime)
                .build();
    }

    @Override
    public StreamCancellable startStream(ConnectorContext context, StreamObserver observer) throws Exception {
        AtomicBoolean running = new AtomicBoolean(true);

        // Configuration
        String customerId = context.getConfiguration("customer_id", String.class).orElseThrow();
        String query = context.getConfiguration("query", String.class).orElseThrow();
        int limit = context.getConfiguration("limit", Integer.class).orElse(-1);

        // Init Client
        GoogleAdsClient googleAdsClient = createGoogleAdsClient(context);

        executor.submit(() -> {
            // GoogleAdsServiceClient IS AutoCloseable, ensuring network resources are freed
            try (GoogleAdsServiceClient googleAdsService = googleAdsClient.getLatestVersion()
                    .createGoogleAdsServiceClient()) {
                logger.info("Starting Google Ads Stream GAQL: {}", query);

                SearchGoogleAdsStreamRequest request = SearchGoogleAdsStreamRequest.newBuilder()
                        .setCustomerId(customerId)
                        .setQuery(query)
                        .build();

                // Google Ads returns ServerStream (gRPC)
                ServerStream<SearchGoogleAdsStreamResponse> stream = googleAdsService.searchStreamCallable()
                        .call(request);
                int count = 0;

                // Iterate through Stream
                for (SearchGoogleAdsStreamResponse response : stream) {
                    if (!running.get())
                        break; // User requested to stop

                    for (GoogleAdsRow row : response.getResultsList()) {
                        if (limit != -1 && count >= limit) {
                            running.set(false);
                            break;
                        }
                        if (!running.get())
                            break;

                        Map<String, Object> record = convertRowToMap(row);
                        observer.onNext(record);
                        count++;
                    }
                }

                logger.info("Google Ads stream completed. Total: {}", count);
                observer.onComplete();

            } catch (Exception e) {
                logger.error("Error in Google Ads stream", e);
                observer.onError(e);
            }
            // Note: No need to close googleAdsClient here
        });

        return () -> {
            logger.info("Requesting stream cancellation");
            running.set(false);
        };
    }

    private GoogleAdsClient createGoogleAdsClient(ConnectorContext context) throws IOException {
        Map<String, Object> config = context.getConfiguration();

        UserCredentials credentials = UserCredentials.newBuilder()
                .setClientId((String) config.get("client_id"))
                .setClientSecret((String) config.get("client_secret"))
                .setRefreshToken((String) config.get("refresh_token"))
                .build();

        GoogleAdsClient.Builder builder = GoogleAdsClient.newBuilder()
                .setCredentials(credentials)
                .setDeveloperToken((String) config.get("developer_token"));

        // Login Customer ID (Manager Account) is optional but necessary if managing
        // multiple sub-accounts
        if (config.containsKey("login_customer_id")) {
            builder.setLoginCustomerId(Long.parseLong((String) config.get("login_customer_id")));
        }

        return builder.build();
    }

    /**
     * Convert GoogleAdsRow (Protobuf) to Flat Map (JSON-like).
     * Using JsonFormat of Protobuf Util to ensure the correct structure.
     */
    private Map<String, Object> convertRowToMap(GoogleAdsRow row) {
        try {
            // 1. Convert Protobuf to JSON String
            // using preservingProtoFieldNames to keep field names as in GAQL (e.g:
            // campaign.id instead of campaignId)
            String json = JsonFormat.printer()
                    .preservingProtoFieldNames()
                    .omittingInsignificantWhitespace()
                    .print(row);

            // 2. Convert JSON String to Map
            Map<String, Object> map = objectMapper.readValue(json, new TypeReference<Map<String, Object>>() {
            });

            return map;

        } catch (Exception e) {
            logger.warn("Failed to convert GoogleAdsRow to Map", e);
            return Collections.emptyMap();
        }
    }
}