# EventHub Loki Consumer

Python application that consumes Azure diagnostic logs from Event Hub and forwards them to Loki/Prometheus.

## Overview

- Reads logs from Azure Event Hub
- Pushes logs to Loki with extracted labels
- Exposes Azure platform metrics as Prometheus gauges
- Supports 16+ Azure resource types out of the box

## Files

| File | Description |
|------|-------------|
| `main.py` | Main consumer application |
| `requirements.txt` | Python dependencies |
| `Dockerfile` | Container build file |
| `.env.example` | Environment variables template |

## Build Image

### Using Docker

```bash
docker build -t eventhub-loki-consumer:v1.0.8 .
```

### Using Azure Container Registry

Replace `your-registry-name` with the name of an existing registry.

```bash
ACR_NAME=your-registry-name
az acr build --registry "$ACR_NAME" --image eventhub-loki-consumer:v1.0.8 .
ACR_LOGIN_SERVER=$(az acr show --name "$ACR_NAME" --query loginServer --output tsv)
IMAGE="$ACR_LOGIN_SERVER/eventhub-loki-consumer:v1.0.8"
```

## Deploy to AKS

### Update Running Deployment

These examples assume you already have a deployment and service. Set `NAMESPACE`
to their namespace and `IMAGE` to an image your cluster can pull (for example,
the Azure Container Registry image above).

```bash
NAMESPACE=your-namespace
kubectl set image deployment/eventhub-loki-consumer \
    "eventhub-loki-consumer=$IMAGE" \
    -n "$NAMESPACE"
```

### Verify Deployment

```bash
# Check pod is running
kubectl get pods -n "$NAMESPACE" -l app=eventhub-loki-consumer

# Check logs
kubectl logs -n "$NAMESPACE" -l app=eventhub-loki-consumer --tail=50

# Check metrics
kubectl port-forward -n "$NAMESPACE" svc/eventhub-loki-consumer 8080:8080
```

From another terminal:

```bash
curl http://localhost:8080/metrics | head -50
```

## Environment Variables

### Required

| Variable | Description |
|----------|-------------|
| `EVENTHUB_CONNECTION_STRING` | Event Hub connection string with Listen permission |
| `EVENTHUB_NAME` | Event Hub name (e.g., `azure-logs`) |
| `LOKI_URL` | Loki push URL (e.g., `http://loki-write:3100`) |

### Optional

| Variable | Default | Description |
|----------|---------|-------------|
| `EVENTHUB_CONSUMER_GROUP` | `$Default` | Consumer group name |
| `LOKI_BATCH_SIZE` | `100` | Logs per batch |
| `LOKI_FLUSH_INTERVAL` | `5.0` | Flush interval (seconds) |
| `LOKI_TENANT_ID` | - | Multi-tenant Loki org ID |
| `LOKI_MAX_RETRIES` | `5` | Max retries on rate limit |
| `METRICS_PORT` | `8080` | Prometheus metrics port |
| `LOG_LEVEL` | `INFO` | Logging level |
| `DEBUG_SERVICEBUS_METRICS` | `false` | Log raw Service Bus metric records |

## Supported Azure Resources

Logs from these resources are automatically labelled:

| Resource | Label |
|----------|-------|
| AKS | `aks` |
| App Service | `appservice` |
| App Service Plan | `appserviceplan` |
| Key Vault | `keyvault` |
| Azure SQL | `sql` |
| Cosmos DB | `cosmosdb` |
| Storage | `storage` |
| Event Hub | `eventhub` |
| Service Bus | `servicebus` |
| Container Registry | `acr` |
| Redis Cache | `redis` |
| Application Gateway | `appgw` |
| Azure Firewall | `firewall` |
| Load Balancer | `lb` |
| Virtual Machines | `vm` |
| VM Scale Sets | `vmss` |

### Service-Specific Labels

When a diagnostic record includes a subscription in its resource ID, the
consumer uses the Azure subscription ID as Loki's `subscription_id` label and
Prometheus's `subscription` label.

In addition to common labels (`resource_type`, `resource_group`, `category`, `level`), these services have enriched labels:

#### Key Vault

| Label | Description |
|-------|-------------|
| `vault_name` | Name of the Key Vault |
| `object_name` | Secret/Key/Certificate name |
| `object_type` | Type: secret, key, or certificate |
| `client_ip` | Caller IP address |
| `caller` | Identity/principal making the request |

#### Service Bus

| Label | Description |
|-------|-------------|
| `servicebus_namespace` | Service Bus namespace name |
| `queue_name` | Queue name (if applicable) |
| `topic_name` | Topic name (if applicable) |
| `subscription_name` | Topic subscription name |
| `entity_type` | `queue` or `topic` |
| `entity_name` | Entity from properties |
| `endpoint` | Connection endpoint |
| `status` | Delivery/operation status |

**Exposed Service Bus Prometheus Metrics:**

When Azure Diagnostic Settings with "AllMetrics" is enabled for Service Bus and sending to this Event Hub, the following metrics are exposed:

| Azure Metric | Prometheus Metric | Description |
|--------------|-------------------|-------------|
| `ThrottledRequests` | `azure_servicebus_throttledrequests_total` | Number of throttled requests |
| `ServerErrors` | `azure_servicebus_servererrors_total` | Server error count |
| `ActiveMessages` | `azure_servicebus_activemessages_average` | Number of active messages in queue/topic |
| `DeadletteredMessages` | `azure_servicebus_deadletteredmessages_average` | Number of dead-lettered messages |
| `IncomingMessages` | `azure_servicebus_incomingmessages_total` | Incoming message count |
| `OutgoingMessages` | `azure_servicebus_outgoingmessages_total` | Outgoing message count |
| `Size` | `azure_servicebus_size_average` | Queue/topic size in bytes |

**Debugging Service Bus Metrics:**

To debug if Service Bus metrics are being received from Event Hub:

```bash
# Enable debug logging for Service Bus metrics
kubectl set env deployment/eventhub-loki-consumer DEBUG_SERVICEBUS_METRICS=true -n "$NAMESPACE"

# Check logs for raw metric records
kubectl logs -n "$NAMESPACE" -l app=eventhub-loki-consumer --tail=100 | grep "DEBUG_SERVICEBUS"

# Also check stats logging every 60 seconds for registered Service Bus metrics
kubectl logs -n "$NAMESPACE" -l app=eventhub-loki-consumer --tail=100 | grep "Service Bus"
```

#### App Service

| Label | Description |
|-------|-------------|
| `site_name` | App Service site name |
| `slot_name` | Deployment slot (`production` if not specified) |
| `app_service_plan` | Hosting plan name |
| `http_method` | HTTP method (GET, POST, etc.) |
| `http_status` | HTTP status code |
| `request_path` | Request URL path (truncated) |
| `client_ip` | Client IP address |
| `user_agent` | User agent string (truncated) |
| `instance_id` | Scale-out instance identifier |
| `function_name` | Azure Function name (if applicable) |

#### Azure SQL

| Label | Description |
|-------|-------------|
| `sql_server` | Logical SQL server name |
| `sql_database` | Database name (when event is database-scoped) |
| `elastic_pool_name` | Elastic Pool name (when event is pool-scoped) |

## Versioning

Use semantic versioning:
- **Patch** (v1.0.x): Bug fixes
- **Minor** (v1.x.0): New features, new resource types
- **Major** (vX.0.0): Breaking changes

## Troubleshooting

| Issue | Solution |
|-------|----------|
| No logs in Loki | Check LOKI_URL is reachable from pod |
| Auth errors | Verify connection string has Listen permission |
| Rate limiting (429) | Consumer handles automatically with backoff |
| Missing labels | Check log format matches Azure diagnostic schema |
| Missing Service Bus metrics | Enable `DEBUG_SERVICEBUS_METRICS=true`, verify Diagnostic Settings with AllMetrics enabled, check logs show `Service Bus metrics exposed:` |
| ThrottledRequests=0 all the time | The metric may legitimately be 0 - check raw Event Hub messages with debug flag |

