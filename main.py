"""
Azure Event Hub to Loki/Prometheus Consumer

This application consumes Azure diagnostic logs and metrics from Event Hub and forwards them to:
- Loki: For log aggregation and querying (push)
- Prometheus: Exposes /metrics endpoint for scraping with Azure platform metrics

Azure diagnostic settings send both logs and metrics to Event Hub. This consumer:
- Forwards logs to Loki for storage and querying
- Converts Azure platform metrics to Prometheus format and exposes them on /metrics

Prometheus metrics use labels compatible with kube-state-metrics:
- kube_cluster: AKS cluster name
- namespace: Kubernetes namespace  
- resource_group: Azure resource group
- resource_type: Simplified resource type (aks, vm, storage, etc.)

Designed to run as a lightweight container in Kubernetes.
"""

import asyncio
import json
import logging
import os
import signal
import sys
import re
import threading
from datetime import datetime
from typing import Any
from collections import defaultdict

import aiohttp
from azure.eventhub.aio import EventHubConsumerClient
from azure.eventhub.extensions.checkpointstoreblobaio import BlobCheckpointStore
from prometheus_client import Counter, Gauge, Histogram, Info, start_http_server, CollectorRegistry, push_to_gateway, REGISTRY

# Configure logging
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("eventhub-loki-consumer")

# ============================================================================
# Prometheus Metrics - These will be scraped by Prometheus
# ============================================================================

# Consumer operational metrics
EVENTS_RECEIVED = Counter(
    'azure_eventhub_events_received_total',
    'Total number of events received from Event Hub',
    ['partition']
)

RECORDS_PROCESSED = Counter(
    'azure_eventhub_records_processed_total',
    'Total number of log records processed',
    ['resource_type', 'category']
)

RECORDS_FAILED = Counter(
    'azure_eventhub_records_failed_total',
    'Total number of records that failed processing',
    ['reason']
)

LOKI_PUSH_DURATION = Histogram(
    'azure_loki_push_duration_seconds',
    'Time spent pushing logs to Loki',
    buckets=[0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]
)

LOKI_BATCH_SIZE = Histogram(
    'azure_loki_batch_size',
    'Number of logs per batch pushed to Loki',
    buckets=[10, 25, 50, 100, 250, 500, 1000]
)

EVENT_HUB_LAG = Gauge(
    'azure_eventhub_consumer_lag_seconds',
    'Lag between event time and processing time',
    ['partition']
)

# Azure resource metrics extracted from diagnostic logs
AZURE_RESOURCE_EVENTS = Counter(
    'azure_resource_events_total',
    'Total events by Azure resource',
    ['resource_type', 'resource_group', 'kube_cluster', 'namespace', 'category', 'level']
)

AZURE_RESOURCE_ERRORS = Counter(
    'azure_resource_errors_total',
    'Total error events by Azure resource',
    ['resource_type', 'resource_group', 'kube_cluster', 'namespace', 'category']
)

# Azure Platform Metrics Counter
AZURE_METRICS_RECEIVED = Counter(
    'azure_platform_metrics_received_total',
    'Total number of Azure platform metrics received',
    ['resource_type', 'metric_name']
)


# ============================================================================
# Azure Platform Metrics Exporter
# ============================================================================

class AzureMetricsExporter:
    """
    Converts Azure platform metrics to Prometheus format.
    
    Azure diagnostic settings with "AllMetrics" send metrics like:
    - node_cpu_usage_percentage
    - node_memory_rss_percentage
    - kube_pod_status_ready
    - etc.
    
    These are converted to Prometheus gauges with labels matching kube-state-metrics:
    - kube_cluster: AKS cluster name
    - namespace: Kubernetes namespace
    - resource_group: Azure resource group
    - node: Node name (when applicable)
    """
    
    # Map of Azure resource types to metric prefixes
    METRIC_PREFIX_MAP = {
        "aks": "azure_aks",
        "vm": "azure_vm",
        "vmss": "azure_vmss",
        "storage": "azure_storage",
        "keyvault": "azure_keyvault",
        "appgw": "azure_appgw",
        "sql": "azure_sql",
        "sql_server": "azure_sql",
        "sql_database": "azure_sql",
        "sql_elastic_pool": "azure_sql",
        "cosmosdb": "azure_cosmosdb",
        "redis": "azure_redis",
        "servicebus": "azure_servicebus",
        "eventhub": "azure_eventhub",
        "acr": "azure_acr",
        "appservice": "azure_appservice",
        "appserviceplan": "azure_appserviceplan",
    }
    
    # Standard labels for all Azure metrics (matching kube-state-metrics conventions)
    # Includes subscription and resource_name for filtering across different Azure resources
    STANDARD_LABELS = ['subscription', 'resource_group', 'resource_name', 'resource_type', 'kube_cluster', 'namespace', 'node', 'pod']
    
    def __init__(self):
        self._gauges: dict[str, Gauge] = {}
        self._lock = threading.Lock()
        self._metrics_info: dict[str, dict] = {}  # Track metric metadata
        logger.info("AzureMetricsExporter initialized")
    
    def _sanitize_metric_name(self, name: str) -> str:
        """Convert Azure metric name to valid Prometheus metric name."""
        # Replace invalid characters with underscore
        sanitized = re.sub(r'[^a-zA-Z0-9_]', '_', name.lower())
        # Remove consecutive underscores
        sanitized = re.sub(r'_+', '_', sanitized)
        # Remove leading/trailing underscores
        sanitized = sanitized.strip('_')
        return sanitized
    
    def _get_or_create_gauge(self, metric_name: str, resource_type: str, description: str = "") -> Gauge:
        """Get existing gauge or create a new one for the metric."""
        prefix = self.METRIC_PREFIX_MAP.get(resource_type, "azure")
        full_name = f"{prefix}_{self._sanitize_metric_name(metric_name)}"
        
        with self._lock:
            if full_name not in self._gauges:
                # Create new gauge with standard labels
                desc = description or f"Azure metric: {metric_name}"
                try:
                    self._gauges[full_name] = Gauge(
                        full_name,
                        desc,
                        self.STANDARD_LABELS
                    )
                    logger.info(f"Created Prometheus gauge: {full_name}")
                except ValueError as e:
                    # Gauge might already exist from a previous run
                    logger.debug(f"Gauge {full_name} already exists: {e}")
            
            return self._gauges.get(full_name)
    
    def record_metric(self, record: dict[str, Any], labels: dict[str, str]) -> bool:
        """
        Record an Azure platform metric as a Prometheus gauge.
        
        Returns True if the record was a metric, False if it was a log.
        """
        # Check if this is a metric record
        metric_name = record.get("metricName") or record.get("MetricName")
        if not metric_name:
            return False
        
        resource_type = labels.get("resource_type", "unknown")
        
        # Debug logging for Service Bus metrics to verify they are being received
        if resource_type == "servicebus":
            logger.debug(f"Service Bus metric received: {metric_name}, record keys: {list(record.keys())}")
        
        # Extract metric values (Azure sends average, minimum, maximum, total, count)
        # Some metrics may be nested in 'properties' or different field names
        metric_values = {}
        
        # Check for values in the record itself
        for key in ["average", "Average", "minimum", "Minimum", "maximum", "Maximum", 
                    "total", "Total", "count", "Count"]:
            if key in record and record[key] is not None:
                try:
                    metric_values[key.lower()] = float(record[key])
                except (ValueError, TypeError) as e:
                    logger.debug(f"Failed to convert {key}={record[key]} to float: {e}")
        
        # Check for nested 'properties' object (some Azure metrics use this format)
        properties = record.get("properties") or record.get("Properties") or {}
        if isinstance(properties, dict):
            for key in ["average", "Average", "minimum", "Minimum", "maximum", "Maximum", 
                        "total", "Total", "count", "Count"]:
                if key in properties and properties[key] is not None and key.lower() not in metric_values:
                    try:
                        metric_values[key.lower()] = float(properties[key])
                    except (ValueError, TypeError):
                        pass
        
        if not metric_values:
            # Try to get a single value
            value = record.get("value") or record.get("Value")
            if value is not None:
                try:
                    metric_values["value"] = float(value)
                except (ValueError, TypeError) as e:
                    logger.debug(f"Failed to convert value={value} to float: {e}")
            else:
                # For Service Bus and other critical metrics, log when we can't extract values
                # This helps diagnose if metrics are arriving but not being processed
                if resource_type in ("servicebus", "eventhub"):
                    logger.warning(f"No metric values found for {resource_type}/{metric_name}. Record: {json.dumps(record)[:500]}")
                return False
        
        # Prepare labels (use empty string for missing labels to avoid high cardinality)
        # Include subscription and resource_name for filtering in Grafana dashboards
        prometheus_labels = {
            'subscription': labels.get('subscription', labels.get('subscription_id', '')),
            'resource_group': labels.get('resource_group', ''),
            'resource_name': labels.get('instance', labels.get('resource_name', labels.get('kube_cluster', ''))),
            'resource_type': resource_type,
            'kube_cluster': labels.get('kube_cluster', ''),
            'namespace': labels.get('namespace', ''),
            'node': labels.get('node', ''),
            'pod': labels.get('pod', ''),
        }
        
        # Track metric received
        AZURE_METRICS_RECEIVED.labels(
            resource_type=resource_type,
            metric_name=self._sanitize_metric_name(metric_name)
        ).inc()
        
        # Record each aggregation type as a separate metric
        recorded_metrics = []
        for agg_type, value in metric_values.items():
            # Create metric name with aggregation suffix
            full_metric_name = f"{metric_name}_{agg_type}" if agg_type != "value" else metric_name
            
            gauge = self._get_or_create_gauge(full_metric_name, resource_type)
            if gauge:
                try:
                    gauge.labels(**prometheus_labels).set(value)
                    recorded_metrics.append(f"{self._sanitize_metric_name(full_metric_name)}={value}")
                except Exception as e:
                    logger.debug(f"Failed to set gauge {full_metric_name}: {e}")
        
        # Log Service Bus metrics at INFO level for monitoring critical metrics
        # These are the metrics specifically needed: ThrottledRequests, ServerErrors, ActiveMessages, DeadletteredMessages
        if resource_type == "servicebus" and recorded_metrics:
            servicebus_critical_metrics = ["throttledrequests", "servererrors", "activemessages", "deadletteredmessages"]
            metric_name_lower = metric_name.lower()
            if any(m in metric_name_lower for m in servicebus_critical_metrics):
                logger.info(f"Service Bus critical metric recorded: {metric_name} -> {recorded_metrics}")
        
        return True
    
    def get_metrics_count(self) -> int:
        """Return the number of unique metrics being tracked."""
        return len(self._gauges)
    
    def get_servicebus_metrics(self) -> list[str]:
        """Return list of Service Bus metric names currently registered."""
        with self._lock:
            return [name for name in self._gauges.keys() if name.startswith("azure_servicebus_")]


# Global metrics exporter instance
azure_metrics_exporter = AzureMetricsExporter()


class LokiPusher:
    """Handles pushing logs to Loki with rate limiting, backoff, and backpressure."""

    def __init__(self, loki_url: str, batch_size: int = 100, flush_interval: float = 5.0,
                 max_retries: int = 3, base_delay: float = 1.0, max_delay: float = 30.0,
                 tenant_id: str = "", max_queue_size: int = 10000):
        self.loki_url = loki_url.rstrip("/") + "/loki/api/v1/push"
        self.batch_size = batch_size
        self.initial_batch_size = batch_size  # Remember original for recovery
        self.flush_interval = flush_interval
        self.max_retries = max_retries
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.tenant_id = tenant_id
        self.max_queue_size = max_queue_size
        self.batch: list[dict[str, Any]] = []
        self.session: aiohttp.ClientSession | None = None
        self._lock = asyncio.Lock()
        self._metrics = {
            "pushed": 0, "failed": 0, "batches": 0, "retries": 0, 
            "dropped_old": 0, "dropped_queue_full": 0, "rate_limit_hits": 0
        }
        self._rate_limited = False
        self._rate_limit_until = 0.0
        self._consecutive_rate_limits = 0
        self._last_success_time = 0.0

    async def start(self):
        """Initialize the HTTP session."""
        timeout = aiohttp.ClientTimeout(total=30)
        headers = {"Content-Type": "application/json"}
        
        # Add tenant ID header for multi-tenant Loki
        if self.tenant_id:
            headers["X-Scope-OrgID"] = self.tenant_id
            logger.info(f"Using Loki tenant ID: {self.tenant_id}")
        
        self.session = aiohttp.ClientSession(
            timeout=timeout,
            headers=headers,
        )
        logger.info(f"LokiPusher started, pushing to {self.loki_url}")
        logger.info(f"Rate limit config: max_retries={self.max_retries}, base_delay={self.base_delay}s, max_delay={self.max_delay}s")

    async def stop(self):
        """Flush remaining logs and close the session."""
        await self.flush()
        if self.session:
            await self.session.close()
        logger.info(f"LokiPusher stopped. Stats: {self._metrics}")

    async def push(self, log_entry: dict[str, Any], labels: dict[str, str]):
        """Add a log entry to the batch with backpressure handling."""
        async with self._lock:
            # Check queue size limit to prevent memory issues
            if len(self.batch) >= self.max_queue_size:
                # Drop oldest entries when queue is full (during sustained rate limiting)
                dropped = len(self.batch) - self.max_queue_size + 1
                self.batch = self.batch[dropped:]
                self._metrics["dropped_queue_full"] += dropped
                if dropped > 100:  # Only log significant drops
                    logger.warning(f"Queue full, dropped {dropped} oldest entries")
            
            self.batch.append({"entry": log_entry, "labels": labels})
            if len(self.batch) >= self.batch_size:
                await self._flush_batch()
    
    def is_rate_limited(self) -> bool:
        """Check if currently rate limited - can be used for backpressure."""
        if not self._rate_limited:
            return False
        current_time = asyncio.get_event_loop().time()
        return current_time < self._rate_limit_until
    
    def get_queue_depth(self) -> int:
        """Return current queue depth for monitoring."""
        return len(self.batch)

    async def flush(self):
        """Force flush the current batch."""
        async with self._lock:
            await self._flush_batch()

    async def _flush_batch(self):
        """Internal method to flush the batch to Loki with retry and backoff."""
        if not self.batch or not self.session:
            return

        # Check if we're in rate limit backoff
        if self._rate_limited:
            current_time = asyncio.get_event_loop().time()
            if current_time < self._rate_limit_until:
                # Still in backoff, skip this batch but keep the entries
                return
            self._rate_limited = False

        # Group by labels
        streams: dict[str, dict] = {}
        for item in self.batch:
            labels = item["labels"]
            label_str = ",".join(f'{k}="{v}"' for k, v in sorted(labels.items()))
            if label_str not in streams:
                streams[label_str] = {"stream": labels, "values": []}

            entry = item["entry"]
            timestamp_ns = str(int(entry.get("timestamp", datetime.utcnow().timestamp()) * 1e9))
            log_line = entry.get("message", json.dumps(entry))
            streams[label_str]["values"].append([timestamp_ns, str(log_line)])

        payload = {"streams": list(streams.values())}
        batch_size = len(self.batch)

        # Retry loop with exponential backoff
        for attempt in range(self.max_retries + 1):
            try:
                async with self.session.post(self.loki_url, json=payload) as response:
                    if response.status == 204 or response.status == 200:
                        # Success - reset rate limit tracking
                        self._consecutive_rate_limits = 0
                        self._last_success_time = asyncio.get_event_loop().time()
                        
                        # Gradually restore batch size after successful pushes
                        if self.batch_size < self.initial_batch_size:
                            self.batch_size = min(self.batch_size + 10, self.initial_batch_size)
                        
                        logger.debug(f"Successfully pushed {batch_size} logs to Loki")
                        self._metrics["pushed"] += batch_size
                        self._metrics["batches"] += 1
                        self.batch.clear()
                        return
                    
                    elif response.status == 429:
                        # Rate limited - apply backoff with adaptive batch sizing
                        self._consecutive_rate_limits += 1
                        self._metrics["rate_limit_hits"] += 1
                        delay = min(self.base_delay * (2 ** attempt), self.max_delay)
                        self._metrics["retries"] += 1
                        
                        # Adaptive batch size reduction
                        if self._consecutive_rate_limits > 2 and self.batch_size > 10:
                            self.batch_size = max(10, self.batch_size // 2)
                            logger.info(f"Reducing batch size to {self.batch_size} due to rate limiting")
                        
                        if attempt < self.max_retries:
                            logger.warning(f"Loki rate limited (429), retrying in {delay:.1f}s "
                                         f"(attempt {attempt + 1}/{self.max_retries}, queue={len(self.batch)})")
                            await asyncio.sleep(delay)
                            continue
                        else:
                            # Max retries reached, enter global backoff
                            self._rate_limited = True
                            backoff_time = min(self.max_delay * (1 + self._consecutive_rate_limits // 5), 120)
                            self._rate_limit_until = asyncio.get_event_loop().time() + backoff_time
                            logger.warning(f"Loki rate limit: backing off for {backoff_time:.0f}s. "
                                         f"Queue depth: {len(self.batch)}. "
                                         f"Consider increasing Loki's ingestion_rate_mb or enabling checkpoint storage.")
                            # Don't clear batch - will retry on next flush
                            return
                    
                    elif response.status == 400:
                        # Bad request - often "entry too far behind"
                        error_text = await response.text()
                        if "entry too far behind" in error_text:
                            # These are old logs that Loki won't accept - drop them
                            self._metrics["dropped_old"] += batch_size
                            logger.debug(f"Dropped {batch_size} old logs (entry too far behind)")
                        else:
                            logger.error(f"Failed to push to Loki: {response.status} - {error_text}")
                            self._metrics["failed"] += batch_size
                        self.batch.clear()
                        return
                    
                    else:
                        # Other error
                        error_text = await response.text()
                        logger.error(f"Failed to push to Loki: {response.status} - {error_text}")
                        self._metrics["failed"] += batch_size
                        self.batch.clear()
                        return

            except asyncio.TimeoutError:
                delay = min(self.base_delay * (2 ** attempt), self.max_delay)
                self._metrics["retries"] += 1
                if attempt < self.max_retries:
                    logger.warning(f"Loki push timeout, retrying in {delay:.1f}s (attempt {attempt + 1}/{self.max_retries})")
                    await asyncio.sleep(delay)
                    continue
                else:
                    logger.error(f"Loki push failed after {self.max_retries} retries (timeout)")
                    self._metrics["failed"] += batch_size
                    self.batch.clear()
                    return
                    
            except Exception as e:
                logger.error(f"Error pushing to Loki: {e}")
                self._metrics["failed"] += batch_size
                self.batch.clear()
                return

    def get_metrics(self) -> dict:
        """Return current metrics."""
        return self._metrics.copy()


class AzureLogParser:
    """Parses Azure diagnostic log formats and extracts labels."""

    # Map of Azure resource types to simplified names
    RESOURCE_TYPE_MAP = {
        "microsoft.containerservice/managedclusters": "aks",
        "microsoft.compute/virtualmachines": "vm",
        "microsoft.compute/virtualmachinescalesets": "vmss",
        "microsoft.web/sites": "appservice",
        "microsoft.web/serverfarms": "appserviceplan",
        "microsoft.storage/storageaccounts": "storage",
        "microsoft.keyvault/vaults": "keyvault",
        "microsoft.network/applicationgateways": "appgw",
        "microsoft.network/azurefirewalls": "firewall",
        "microsoft.network/loadbalancers": "lb",
        "microsoft.sql/servers": "sql_server",
        "microsoft.sql/servers/databases": "sql_database",
        "microsoft.sql/servers/elasticpools": "sql_elastic_pool",
        "microsoft.documentdb/databaseaccounts": "cosmosdb",
        "microsoft.servicebus/namespaces": "servicebus",
        "microsoft.eventhub/namespaces": "eventhub",
        "microsoft.containerregistry/registries": "acr",
        "microsoft.cache/redis": "redis",
    }

    # Regex for sanitizing label values
    LABEL_SANITIZE_REGEX = re.compile(r'[^a-zA-Z0-9_\-./]')

    @classmethod
    def parse_records(cls, event_data: str | bytes) -> list[dict[str, Any]]:
        """Parse Azure diagnostic log format."""
        try:
            if isinstance(event_data, bytes):
                event_data = event_data.decode("utf-8")

            data = json.loads(event_data)

            # Azure Monitor sends records in a "records" array
            if isinstance(data, dict) and "records" in data:
                return data["records"]
            elif isinstance(data, list):
                return data
            else:
                return [data]
        except json.JSONDecodeError as e:
            logger.warning(f"Failed to parse JSON: {e}")
            return [{"raw_message": str(event_data)[:1000]}]

    @classmethod
    def extract_labels(cls, record: dict[str, Any]) -> dict[str, str]:
        """
        Extract Loki labels from an Azure diagnostic log record.
        
        Labels are designed to be compatible with kube-state-metrics and
        prometheus-node-exporter naming conventions for consistency in Grafana.
        
        Label mapping:
        - job: identifies the log source (like kube-state-metrics uses)
        - namespace: Kubernetes namespace (matches kube-state-metrics)
        - pod: Pod name (matches kube-state-metrics)
        - container: Container name (matches kube-state-metrics)
        - node: Node name when available
        - instance: Resource instance identifier
        - cluster: AKS cluster name
        """
        labels = {
            "job": "azure-diagnostics",  # Matches Prometheus job label convention
        }

        # Extract category/table - useful for filtering log types
        category = record.get("category") or record.get("Category") or record.get("operationName", "")
        if category:
            # Simplify category names
            labels["category"] = cls._sanitize_label(category.split("/")[-1])

        # Extract resource information from resourceId
        resource_id = record.get("resourceId") or record.get("ResourceId") or ""
        if resource_id:
            parts = resource_id.lower().split("/")

            # Extract the Azure subscription ID
            if "subscriptions" in parts:
                idx = parts.index("subscriptions")
                if idx + 1 < len(parts):
                    labels["subscription_id"] = parts[idx + 1]

            # Extract resource group (keep Azure naming, commonly used)
            if "resourcegroups" in parts:
                idx = parts.index("resourcegroups")
                if idx + 1 < len(parts):
                    labels["resource_group"] = cls._sanitize_label(parts[idx + 1])

            # Extract resource type and name
            if "providers" in parts:
                idx = parts.index("providers")
                if idx + 2 < len(parts):
                    resource_type = f"{parts[idx + 1]}/{parts[idx + 2]}"
                    if resource_type == "microsoft.sql/servers" and idx + 4 < len(parts):
                        child_type = parts[idx + 4]
                        if child_type in ("databases", "elasticpools"):
                            resource_type = f"{resource_type}/{child_type}"
                    labels["resource_type"] = cls.RESOURCE_TYPE_MAP.get(
                        resource_type, cls._sanitize_label(parts[idx + 2])
                    )
                # Get resource name - use 'kube_cluster' for AKS, 'instance' for others
                # This aligns with kube-state-metrics which uses 'kube_cluster' label
                if len(parts) > idx + 3:
                    resource_name = cls._sanitize_label(parts[-1])
                    resource_type_lower = resource_type if 'resource_type' in dir() else ""
                    
                    if "containerservice/managedclusters" in resource_id.lower():
                        labels["kube_cluster"] = resource_name  # Matches kube-state-metrics
                    else:
                        labels["instance"] = resource_name  # Matches Prometheus convention

        # Extract operation name
        operation = record.get("operationName") or record.get("OperationName") or ""
        if operation:
            # Take just the last part of operation name
            labels["operation"] = cls._sanitize_label(operation.split("/")[-1])[:50]

        # Extract level/severity - matches common log level conventions
        level = record.get("level") or record.get("Level") or record.get("severity") or ""
        if level:
            labels["level"] = str(level).lower()

        # Extract result type
        result_type = record.get("resultType") or record.get("ResultType") or ""
        if result_type:
            labels["result"] = str(result_type).lower()

        # Kubernetes-specific labels (kube-state-metrics compatible)
        if "properties" in record:
            props = record["properties"]
            if isinstance(props, dict):
                # Container name - matches kube-state-metrics 'container' label
                for key in ["containerName", "ContainerName", "container"]:
                    if key in props and props[key]:
                        labels["container"] = cls._sanitize_label(props[key])
                        break

                # Pod name - matches kube-state-metrics 'pod' label
                for key in ["podName", "PodName", "pod"]:
                    if key in props and props[key]:
                        labels["pod"] = cls._sanitize_label(props[key])
                        break

                # Namespace - matches kube-state-metrics 'namespace' label
                for key in ["namespace", "Namespace", "k8s_namespace", "kubernetesNamespace"]:
                    if key in props and props[key]:
                        labels["namespace"] = cls._sanitize_label(props[key])
                        break

                # Node name - matches prometheus-node-exporter 'node' label
                for key in ["nodeName", "NodeName", "node", "host"]:
                    if key in props and props[key]:
                        labels["node"] = cls._sanitize_label(props[key])
                        break

                # Deployment/workload info when available
                for key in ["deploymentName", "deployment"]:
                    if key in props and props[key]:
                        labels["deployment"] = cls._sanitize_label(props[key])
                        break

                # DaemonSet when available
                for key in ["daemonSetName", "daemonset"]:
                    if key in props and props[key]:
                        labels["daemonset"] = cls._sanitize_label(props[key])
                        break

                # StatefulSet when available
                for key in ["statefulSetName", "statefulset"]:
                    if key in props and props[key]:
                        labels["statefulset"] = cls._sanitize_label(props[key])
                        break

                # ReplicaSet when available
                for key in ["replicaSetName", "replicaset"]:
                    if key in props and props[key]:
                        labels["replicaset"] = cls._sanitize_label(props[key])
                        break

                # App label - from Kubernetes labels or service name
                for key in ["app", "appName", "app.kubernetes.io/name", "serviceName", "service"]:
                    if key in props and props[key]:
                        labels["app"] = cls._sanitize_label(props[key])
                        break
                
                # If no app label found, try to extract from pod name (common pattern: app-xxxxx-xxxxx)
                if "app" not in labels and "pod" in labels:
                    pod_name = labels["pod"]
                    # Extract app name from pod name (remove trailing hash segments)
                    parts = pod_name.rsplit("-", 2)
                    if len(parts) >= 3:
                        # Likely format: app-replicaset-pod or app-deployment-xxx-xxx
                        labels["app"] = parts[0]
                    elif len(parts) == 2 and len(parts[1]) >= 5:
                        # Likely format: app-xxxxx
                        labels["app"] = parts[0]

                # Workload label - unified workload name (deployment, daemonset, statefulset, etc.)
                if "deployment" in labels:
                    labels["workload"] = labels["deployment"]
                    labels["workload_type"] = "deployment"
                elif "daemonset" in labels:
                    labels["workload"] = labels["daemonset"]
                    labels["workload_type"] = "daemonset"
                elif "statefulset" in labels:
                    labels["workload"] = labels["statefulset"]
                    labels["workload_type"] = "statefulset"
                elif "replicaset" in labels:
                    labels["workload"] = labels["replicaset"]
                    labels["workload_type"] = "replicaset"

        # ========================================================================
        # Service-specific label extraction
        # ========================================================================
        resource_type = labels.get("resource_type", "")
        
        # Key Vault specific labels
        if resource_type == "keyvault":
            # Extract vault name from resourceId
            if resource_id:
                parts = resource_id.lower().split("/")
                if "vaults" in parts:
                    idx = parts.index("vaults")
                    if idx + 1 < len(parts):
                        labels["vault_name"] = cls._sanitize_label(parts[idx + 1])
            
            # Extract Key Vault specific properties
            if "properties" in record:
                props = record["properties"]
                if isinstance(props, dict):
                    # Secret/Key/Certificate name
                    for key in ["id", "secretName", "keyName", "certificateName", "objectName"]:
                        if key in props and props[key]:
                            val = str(props[key])
                            # Extract name from Key Vault URI if needed
                            if "/" in val:
                                val = val.split("/")[-1]
                            labels["object_name"] = cls._sanitize_label(val)
                            break
                    
                    # Object type (secret, key, certificate)
                    for key in ["objectType", "ObjectType"]:
                        if key in props and props[key]:
                            labels["object_type"] = cls._sanitize_label(props[key])
                            break
                    
                    # Client IP for audit logs
                    for key in ["clientIp", "callerIpAddress", "CallerIPAddress"]:
                        if key in props and props[key]:
                            labels["client_ip"] = cls._sanitize_label(props[key])
                            break
                    
                    # Identity/caller info
                    for key in ["identity", "caller", "principalId"]:
                        if key in props and props[key]:
                            labels["caller"] = cls._sanitize_label(str(props[key])[:64])
                            break

        # Service Bus specific labels
        elif resource_type == "servicebus":
            # Extract namespace name from resourceId
            if resource_id:
                parts = resource_id.lower().split("/")
                if "namespaces" in parts:
                    idx = parts.index("namespaces")
                    if idx + 1 < len(parts):
                        labels["servicebus_namespace"] = cls._sanitize_label(parts[idx + 1])
                
                # Extract queue/topic name
                if "queues" in parts:
                    idx = parts.index("queues")
                    if idx + 1 < len(parts):
                        labels["queue_name"] = cls._sanitize_label(parts[idx + 1])
                        labels["entity_type"] = "queue"
                elif "topics" in parts:
                    idx = parts.index("topics")
                    if idx + 1 < len(parts):
                        labels["topic_name"] = cls._sanitize_label(parts[idx + 1])
                        labels["entity_type"] = "topic"
                    # Check for subscription
                    if "subscriptions" in parts:
                        idx = parts.index("subscriptions")
                        if idx + 1 < len(parts):
                            labels["subscription_name"] = cls._sanitize_label(parts[idx + 1])
            
            # Extract Service Bus specific properties
            if "properties" in record:
                props = record["properties"]
                if isinstance(props, dict):
                    # Message count metrics
                    for key in ["EntityName", "entityName"]:
                        if key in props and props[key]:
                            labels["entity_name"] = cls._sanitize_label(props[key])
                            break
                    
                    # Endpoint for connection logs
                    for key in ["Endpoint", "endpoint"]:
                        if key in props and props[key]:
                            labels["endpoint"] = cls._sanitize_label(props[key])
                            break
                    
                    # Status for delivery/error tracking
                    for key in ["Status", "status", "deliveryStatus"]:
                        if key in props and props[key]:
                            labels["status"] = cls._sanitize_label(props[key])
                            break

        # App Service specific labels
        elif resource_type in ("appservice", "appserviceplan"):
            # Extract site/app name from resourceId
            if resource_id:
                parts = resource_id.lower().split("/")
                if "sites" in parts:
                    idx = parts.index("sites")
                    if idx + 1 < len(parts):
                        labels["site_name"] = cls._sanitize_label(parts[idx + 1])
                
                # Extract slot name if present
                if "slots" in parts:
                    idx = parts.index("slots")
                    if idx + 1 < len(parts):
                        labels["slot_name"] = cls._sanitize_label(parts[idx + 1])
                else:
                    labels["slot_name"] = "production"  # Default slot
                
                # Extract App Service Plan name
                if "serverfarms" in parts:
                    idx = parts.index("serverfarms")
                    if idx + 1 < len(parts):
                        labels["app_service_plan"] = cls._sanitize_label(parts[idx + 1])
            
            # Extract App Service specific properties
            if "properties" in record:
                props = record["properties"]
                if isinstance(props, dict):
                    # HTTP request details
                    for key in ["httpMethod", "HttpMethod", "method"]:
                        if key in props and props[key]:
                            labels["http_method"] = cls._sanitize_label(props[key])
                            break
                    
                    # HTTP status code
                    for key in ["httpStatusCode", "HttpStatusCode", "statusCode", "ScStatus"]:
                        if key in props and props[key]:
                            labels["http_status"] = cls._sanitize_label(str(props[key]))
                            break
                    
                    # Request URL/path
                    for key in ["requestUri", "csUriStem", "CsUriStem", "path"]:
                        if key in props and props[key]:
                            # Truncate long URLs
                            labels["request_path"] = cls._sanitize_label(props[key][:100])
                            break
                    
                    # Client IP
                    for key in ["clientIp", "cIp", "CIp", "clientIP"]:
                        if key in props and props[key]:
                            labels["client_ip"] = cls._sanitize_label(props[key])
                            break
                    
                    # User agent (truncated)
                    for key in ["userAgent", "csUserAgent", "CsUserAgent"]:
                        if key in props and props[key]:
                            labels["user_agent"] = cls._sanitize_label(props[key][:50])
                            break
                    
                    # Instance ID for scale-out scenarios
                    for key in ["instanceId", "InstanceId", "roleInstance", "RoleInstance"]:
                        if key in props and props[key]:
                            labels["instance_id"] = cls._sanitize_label(props[key])
                            break
                    
                    # Function name for Azure Functions
                    for key in ["functionName", "FunctionName"]:
                        if key in props and props[key]:
                            labels["function_name"] = cls._sanitize_label(props[key])
                            break

        # Azure SQL specific labels (server, database, elastic pool)
        elif resource_type in ("sql_server", "sql_database", "sql_elastic_pool"):
            if resource_id:
                parts = resource_id.lower().split("/")

                if "servers" in parts:
                    idx = parts.index("servers")
                    if idx + 1 < len(parts):
                        labels["sql_server"] = cls._sanitize_label(parts[idx + 1])

                if "databases" in parts:
                    idx = parts.index("databases")
                    if idx + 1 < len(parts):
                        labels["sql_database"] = cls._sanitize_label(parts[idx + 1])

                if "elasticpools" in parts:
                    idx = parts.index("elasticpools")
                    if idx + 1 < len(parts):
                        labels["elastic_pool_name"] = cls._sanitize_label(parts[idx + 1])

            # Fallback to properties if available in payload
            if "properties" in record:
                props = record["properties"]
                if isinstance(props, dict):
                    for key in ["serverName", "ServerName", "logicalServerName"]:
                        if key in props and props[key] and "sql_server" not in labels:
                            labels["sql_server"] = cls._sanitize_label(props[key])
                            break

                    for key in ["databaseName", "DatabaseName"]:
                        if key in props and props[key] and "sql_database" not in labels:
                            labels["sql_database"] = cls._sanitize_label(props[key])
                            break

                    for key in ["elasticPoolName", "ElasticPoolName", "poolName"]:
                        if key in props and props[key] and "elastic_pool_name" not in labels:
                            labels["elastic_pool_name"] = cls._sanitize_label(props[key])
                            break

        return labels

    @classmethod
    def _sanitize_label(cls, value: str) -> str:
        """Sanitize a label value for Loki."""
        if not value:
            return ""
        # Replace invalid characters with underscore
        sanitized = cls.LABEL_SANITIZE_REGEX.sub("_", str(value))
        # Truncate to reasonable length
        return sanitized[:128]

    @classmethod
    def extract_log_entry(cls, record: dict[str, Any]) -> dict[str, Any]:
        """Extract log entry with timestamp and message."""
        # Try to get timestamp from various fields
        timestamp = None
        for ts_field in ["time", "Time", "timeGenerated", "TimeGenerated", "timestamp", "eventTimestamp"]:
            if ts_field in record:
                try:
                    ts_str = record[ts_field]
                    if isinstance(ts_str, str):
                        # Handle ISO format with Z or timezone
                        ts_str = ts_str.replace("Z", "+00:00")
                        if "." in ts_str and "+" in ts_str:
                            # Truncate microseconds if too long
                            parts = ts_str.split("+")
                            date_part = parts[0]
                            if "." in date_part:
                                main, micro = date_part.rsplit(".", 1)
                                micro = micro[:6]  # Max 6 digits for microseconds
                                date_part = f"{main}.{micro}"
                            ts_str = f"{date_part}+{parts[1]}"
                        timestamp = datetime.fromisoformat(ts_str).timestamp()
                    elif isinstance(ts_str, (int, float)):
                        timestamp = float(ts_str)
                    break
                except Exception as e:
                    logger.debug(f"Failed to parse timestamp from {ts_field}: {e}")
                    continue

        if timestamp is None:
            timestamp = datetime.utcnow().timestamp()

        # Try to extract message from various fields
        message = None
        for msg_field in ["message", "Message", "msg", "log", "Log", "log_s", "properties"]:
            if msg_field in record:
                val = record[msg_field]
                if isinstance(val, str) and val.strip():
                    message = val
                    break
                elif isinstance(val, dict):
                    # For properties, include the whole thing as JSON
                    message = json.dumps(val, default=str)
                    break

        if message is None:
            # Use the full record as JSON, but exclude redundant fields
            simplified = {k: v for k, v in record.items()
                          if k.lower() not in ["resourceid", "time", "category", "operationname"]}
            message = json.dumps(simplified, default=str)

        return {
            "timestamp": timestamp,
            "message": message,
        }


class EventHubLokiConsumer:
    """Main consumer that connects Event Hub to Loki and exposes Prometheus metrics."""

    def __init__(self):
        # Event Hub configuration
        self.connection_string = os.environ["EVENTHUB_CONNECTION_STRING"]
        self.eventhub_name = os.environ["EVENTHUB_NAME"]
        self.consumer_group = os.getenv("EVENTHUB_CONSUMER_GROUP", "$Default")

        # Checkpoint store (optional but recommended for production)
        self.checkpoint_connection_string = os.getenv("CHECKPOINT_STORAGE_CONNECTION_STRING")
        self.checkpoint_container = os.getenv("CHECKPOINT_CONTAINER_NAME", "eventhub-checkpoints")

        # Loki configuration
        self.loki_url = os.environ["LOKI_URL"]
        self.batch_size = int(os.getenv("LOKI_BATCH_SIZE", "100"))
        self.flush_interval = float(os.getenv("LOKI_FLUSH_INTERVAL", "5.0"))
        self.loki_tenant_id = os.getenv("LOKI_TENANT_ID", "")  # X-Scope-OrgID for multi-tenant Loki
        
        # Rate limiting configuration
        self.max_retries = int(os.getenv("LOKI_MAX_RETRIES", "3"))
        self.retry_base_delay = float(os.getenv("LOKI_RETRY_BASE_DELAY", "1.0"))
        self.retry_max_delay = float(os.getenv("LOKI_RETRY_MAX_DELAY", "30.0"))
        
        # Log age filtering - drop logs older than this to avoid Loki rejection
        # Default 1 hour (3600s) matches Loki's default reject_old_samples_max_age
        self.max_log_age_seconds = int(os.getenv("MAX_LOG_AGE_SECONDS", "3600"))

        # Prometheus configuration
        self.metrics_port = int(os.getenv("METRICS_PORT", "8080"))
        self.pushgateway_url = os.getenv("PROMETHEUS_PUSHGATEWAY_URL", "")

        # Processing configuration
        self.max_batch_size = int(os.getenv("EVENTHUB_MAX_BATCH_SIZE", "100"))
        self.prefetch = int(os.getenv("EVENTHUB_PREFETCH", "300"))

        # Internal state
        self.client: EventHubConsumerClient | None = None
        self.loki_pusher: LokiPusher | None = None
        self.running = False
        self._flush_task: asyncio.Task | None = None
        self._stats = {
            "events_processed": 0, 
            "records_processed": 0, 
            "metrics_processed": 0, 
            "logs_dropped_old": 0,
            "errors": 0
        }

    async def on_event_batch(self, partition_context, events):
        """Process a batch of events from Event Hub."""
        if not events:
            return

        partition_id = partition_context.partition_id

        for event in events:
            try:
                # Track event received
                EVENTS_RECEIVED.labels(partition=partition_id).inc()

                # Calculate lag
                if event.enqueued_time:
                    lag = (datetime.utcnow() - event.enqueued_time.replace(tzinfo=None)).total_seconds()
                    EVENT_HUB_LAG.labels(partition=partition_id).set(lag)

                # Parse the event body
                event_data = event.body_as_str()
                records = AzureLogParser.parse_records(event_data)
                
                # Debug dump: Log raw Service Bus metric records when DEBUG_SERVICEBUS_METRICS is set
                # This helps diagnose if metrics are arriving but not being exposed to Prometheus
                if os.getenv("DEBUG_SERVICEBUS_METRICS", "").lower() == "true":
                    for record in records:
                        resource_id = record.get("resourceId", "") or record.get("ResourceId", "")
                        metric_name = record.get("metricName") or record.get("MetricName")
                        if "servicebus" in resource_id.lower() and metric_name:
                            logger.info(f"DEBUG_SERVICEBUS: Raw metric record: {json.dumps(record)}")

                for record in records:
                    labels = AzureLogParser.extract_labels(record)
                    labels["partition"] = partition_id

                    # Track metrics for Prometheus
                    resource_type = labels.get("resource_type", "unknown")
                    category = labels.get("category", "unknown")
                    level = labels.get("level", "unknown")
                    resource_group = labels.get("resource_group", "unknown")
                    kube_cluster = labels.get("kube_cluster", "unknown")
                    namespace = labels.get("namespace", "unknown")

                    # Check if this is a metric record (from AllMetrics diagnostic setting)
                    # Azure metrics have metricName field, logs don't
                    is_metric = azure_metrics_exporter.record_metric(record, labels)
                    
                    if is_metric:
                        # Metrics are exposed via Prometheus, don't push to Loki
                        self._stats["metrics_processed"] = self._stats.get("metrics_processed", 0) + 1
                        continue

                    # This is a log record - process normally
                    RECORDS_PROCESSED.labels(
                        resource_type=resource_type,
                        category=category
                    ).inc()

                    AZURE_RESOURCE_EVENTS.labels(
                        resource_type=resource_type,
                        resource_group=resource_group,
                        kube_cluster=kube_cluster,
                        namespace=namespace,
                        category=category,
                        level=level
                    ).inc()

                    # Track errors specifically
                    if level in ("error", "critical", "fatal"):
                        AZURE_RESOURCE_ERRORS.labels(
                            resource_type=resource_type,
                            resource_group=resource_group,
                            kube_cluster=kube_cluster,
                            namespace=namespace,
                            category=category
                        ).inc()

                    log_entry = AzureLogParser.extract_log_entry(record)
                    
                    # Filter out old logs that Loki will reject
                    log_timestamp = log_entry.get("timestamp", 0)
                    current_time = datetime.utcnow().timestamp()
                    log_age = current_time - log_timestamp
                    
                    if log_age > self.max_log_age_seconds:
                        self._stats["logs_dropped_old"] += 1
                        # Only log occasionally to avoid spam
                        if self._stats["logs_dropped_old"] % 1000 == 1:
                            logger.debug(f"Dropping log {log_age:.0f}s old (max age: {self.max_log_age_seconds}s)")
                        continue
                    
                    await self.loki_pusher.push(log_entry, labels)
                    self._stats["records_processed"] += 1

                self._stats["events_processed"] += 1

            except Exception as e:
                logger.error(f"Error processing event: {e}", exc_info=True)
                RECORDS_FAILED.labels(reason="processing_error").inc()
                self._stats["errors"] += 1

        # Update checkpoint after processing batch
        await partition_context.update_checkpoint()

    async def on_error(self, partition_context, error):
        """Handle errors from Event Hub."""
        if partition_context:
            logger.error(f"Error in partition {partition_context.partition_id}: {error}")
        else:
            logger.error(f"Error in consumer: {error}")
        RECORDS_FAILED.labels(reason="eventhub_error").inc()
        self._stats["errors"] += 1

    async def on_partition_initialize(self, partition_context):
        """Called when a partition is initialized."""
        logger.info(f"Partition {partition_context.partition_id} initialized")

    async def on_partition_close(self, partition_context, reason):
        """Called when a partition is closed."""
        logger.info(f"Partition {partition_context.partition_id} closed: {reason}")

    async def _periodic_flush(self):
        """Periodically flush logs to Loki and log stats."""
        stats_interval = 60  # Log stats every 60 seconds
        last_stats_time = asyncio.get_event_loop().time()

        while self.running:
            await asyncio.sleep(self.flush_interval)
            if self.loki_pusher:
                await self.loki_pusher.flush()

            # Log stats periodically
            current_time = asyncio.get_event_loop().time()
            if current_time - last_stats_time >= stats_interval:
                loki_metrics = self.loki_pusher.get_metrics() if self.loki_pusher else {}
                metrics_processed = self._stats.get('metrics_processed', 0)
                prometheus_gauges = azure_metrics_exporter.get_metrics_count()
                logs_dropped_old = self._stats.get('logs_dropped_old', 0)
                servicebus_metrics = azure_metrics_exporter.get_servicebus_metrics()
                logger.info(f"Stats: events={self._stats['events_processed']}, "
                            f"logs={self._stats['records_processed']}, "
                            f"metrics={metrics_processed}, "
                            f"prometheus_gauges={prometheus_gauges}, "
                            f"errors={self._stats['errors']}, "
                            f"logs_dropped_old={logs_dropped_old}, "
                            f"loki_pushed={loki_metrics.get('pushed', 0)}, "
                            f"loki_failed={loki_metrics.get('failed', 0)}, "
                            f"loki_retries={loki_metrics.get('retries', 0)}")
                # Log Service Bus metrics specifically for visibility
                if servicebus_metrics:
                    logger.info(f"Service Bus metrics exposed: {servicebus_metrics}")
                else:
                    logger.warning("No Service Bus metrics have been exposed yet. "
                                   "Check if Service Bus diagnostic settings with AllMetrics are enabled "
                                   "and sending to this Event Hub.")
                last_stats_time = current_time

    async def start(self):
        """Start the consumer."""
        logger.info("Starting EventHub to Loki consumer...")

        # Start Prometheus metrics server
        logger.info(f"Starting Prometheus metrics server on port {self.metrics_port}")
        start_http_server(self.metrics_port)
        logger.info(f"Prometheus metrics available at http://0.0.0.0:{self.metrics_port}/metrics")

        # Initialize Loki pusher with rate limiting
        self.loki_pusher = LokiPusher(
            self.loki_url,
            batch_size=self.batch_size,
            flush_interval=self.flush_interval,
            max_retries=self.max_retries,
            base_delay=self.retry_base_delay,
            max_delay=self.retry_max_delay,
            tenant_id=self.loki_tenant_id,
        )
        await self.loki_pusher.start()

        # Initialize checkpoint store if configured
        checkpoint_store = None
        if self.checkpoint_connection_string:
            checkpoint_store = BlobCheckpointStore.from_connection_string(
                self.checkpoint_connection_string,
                container_name=self.checkpoint_container,
            )
            logger.info(f"Using blob checkpoint store: {self.checkpoint_container}")

        # Initialize Event Hub client
        self.client = EventHubConsumerClient.from_connection_string(
            self.connection_string,
            consumer_group=self.consumer_group,
            eventhub_name=self.eventhub_name,
            checkpoint_store=checkpoint_store,
        )

        self.running = True
        self._flush_task = asyncio.create_task(self._periodic_flush())

        logger.info(f"Connected to Event Hub: {self.eventhub_name}")
        logger.info(f"Consumer group: {self.consumer_group}")
        logger.info(f"Pushing to Loki: {self.loki_url}")

        # Start receiving events
        async with self.client:
            await self.client.receive_batch(
                on_event_batch=self.on_event_batch,
                on_error=self.on_error,
                on_partition_initialize=self.on_partition_initialize,
                on_partition_close=self.on_partition_close,
                starting_position="@latest",  # Start from latest, ignore historical
                max_batch_size=self.max_batch_size,
                prefetch=self.prefetch,
            )

    async def stop(self):
        """Stop the consumer gracefully."""
        logger.info("Stopping consumer...")
        self.running = False

        if self._flush_task:
            self._flush_task.cancel()
            try:
                await self._flush_task
            except asyncio.CancelledError:
                pass

        if self.loki_pusher:
            await self.loki_pusher.stop()

        if self.client:
            await self.client.close()

        logger.info(f"Consumer stopped. Final stats: {self._stats}")


async def main():
    """Main entry point."""
    consumer = EventHubLokiConsumer()

    # Handle shutdown signals
    loop = asyncio.get_event_loop()
    shutdown_event = asyncio.Event()

    def signal_handler():
        logger.info("Received shutdown signal")
        shutdown_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, signal_handler)
        except NotImplementedError:
            # Windows doesn't support add_signal_handler
            signal.signal(sig, lambda s, f: signal_handler())

    try:
        # Run consumer until shutdown signal
        consumer_task = asyncio.create_task(consumer.start())
        shutdown_task = asyncio.create_task(shutdown_event.wait())

        done, pending = await asyncio.wait(
            [consumer_task, shutdown_task],
            return_when=asyncio.FIRST_COMPLETED,
        )

        for task in pending:
            task.cancel()

    except Exception as e:
        logger.error(f"Consumer failed: {e}", exc_info=True)
    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(main())
