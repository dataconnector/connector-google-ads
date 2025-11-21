# Google Ads Connector

Google Ads Connector is a plug-in for the Universal Data Connectors (UDC) runtime that exposes Google Ads reporting data through the shared `DataSource` and `DataStreamSource` SPI.
It converts Google Ads Query Language (GAQL) responses into flat maps so downstream consumers can use the same schema-agnostic payloads as every other connector.

## Features

- Batch read via GAQL search with automatic pagination
- Streaming mode that emits rows as they arrive and supports cancellation
- JSON output that preserves original GAQL field naming (e.g. `campaign.id`)
- Standardized metadata (name, version, author) exposed through the UDC SPI

## Prerequisites

- JDK 21+
- Maven 3.9+
- Access to a Google Ads account with an enabled developer token
- OAuth2 client configured for the Ads API (client id/secret + refresh token)

## Configuration

Provide the connector configuration through `ConnectorContext#getConfiguration()` using the following keys:

| Key | Type | Description |
| --- | --- | --- |
| `client_id` | string | OAuth client id of the Google Cloud project |
| `client_secret` | string | OAuth client secret |
| `refresh_token` | string | Refresh token generated for the Ads API scope |
| `developer_token` | string | Google Ads developer token |
| `customer_id` | string | Target customer id (without dashes) |
| `login_customer_id` | string (optional) | Manager account id when operating MCC hierarchies |
| `query` | string | GAQL statement defining the report you need |
| `limit` | integer (optional) | Maximum number of rows when streaming (`-1` means unlimited) |

Example JSON payload:

```json
{
  "client_id": "123.apps.googleusercontent.com",
  "client_secret": "secret",
  "refresh_token": "1//0foo",
  "developer_token": "abcd1234",
  "customer_id": "1234567890",
  "login_customer_id": "0987654321",
  "query": "SELECT campaign.id, metrics.impressions FROM campaign WHERE segments.date DURING LAST_7_DAYS",
  "limit": 5000
}
```

## Usage

### Batch mode

```java
ConnectorContext context = ... // supply config map above
GoogleAdsConnector connector = new GoogleAdsConnector();
ConnectorResult result = connector.read(context);
```

`ConnectorResult#getRecords()` contains a list of JSON-like maps representing the rows returned by GAQL.

### Streaming mode

```java
StreamObserver<Map<String, Object>> observer = ...;
StreamCancellable cancellable = connector.startStream(context, observer);
// call cancellable.cancel() to stop early
```

Streaming uses the Google Ads gRPC `ServerStream` API under the hood and respects the optional `limit` parameter.

## Building

```bash
mvn -B clean verify
```

## Releasing

1. Update the version in `pom.xml`
2. Add a changelog entry under the appropriate version
3. Commit changes and create a SemVer tag (`vX.Y.Z`)
4. Push the tag and create a GitHub release (if applicable)
