# =============================================================================
# kafka_client.py — Kafka AdminClient wrapper for metrics collection
#
# This is the core of the application. It wraps kafka-python's AdminClient
# and KafkaConsumer to collect:
#   1. Topic metadata (partitions, replication factor)
#   2. Consumer group lag (end offset - committed offset per partition)
#   3. Message throughput estimate (messages/sec)
#   4. Dead-letter topic detection (topics ending in .DLT or .dlt)
#
# WHY ADMINLIENT INSTEAD OF JMX?
# Kafka exposes deep metrics via JMX (Java Management Extensions), but JMX
# requires a Java agent and is complex to set up. The AdminClient API is
# available in every Kafka client library and gives us everything we need:
# topic lists, partition metadata, and consumer group offsets.
#
# LAG FORMULA (the key concept interviewers ask about):
#   lag = log_end_offset - committed_offset
#
# log_end_offset  = the offset of the next message that WILL be written
#                   (i.e. the total number of messages in the partition)
# committed_offset = the offset the consumer GROUP has confirmed processing up to
# lag              = how many messages the consumer is BEHIND the producer
#
# A lag of 0 means the consumer is fully caught up.
# A high lag means the consumer is falling behind — either slow processing
# or a consumer that has crashed and stopped committing.
# =============================================================================

import time                         # for throughput calculation timestamps
import logging                      # for logging connection events and errors
from collections import defaultdict  # for building per-topic lag aggregations
from datetime import datetime        # for ISO timestamps in history records

log = logging.getLogger("kafka-client")


class KafkaMetricsClient:
    """
    Collects and caches Kafka cluster metrics for the dashboard.

    DESIGN DECISIONS:
    1. Lazy connection: the AdminClient is created on first use, not at __init__.
       This means the Flask app starts even if Kafka is temporarily unreachable.

    2. In-memory lag history: we keep a rolling buffer of the last 30 lag readings
       per (topic, consumer_group) pair. This powers the sparkline charts without
       needing a database.

    3. Throughput estimation: we track message counts across two consecutive polls
       and compute the delta to estimate messages/sec. This is an approximation —
       a real production system would use Kafka's internal metrics via JMX or
       the metrics reporter API.

    4. Single instance: the Flask app creates one KafkaMetricsClient and reuses it
       for every request. This avoids the overhead of creating a new AdminClient
       connection on every /api/metrics poll.
    """

    # Maximum number of lag history data points to keep per (topic, group) pair.
    # 30 data points × 5-second poll interval = 2.5 minutes of history.
    MAX_HISTORY_LENGTH = 30

    def __init__(self, bootstrap_servers: str) -> None:
        """
        Args:
            bootstrap_servers: Kafka broker address(es), e.g. "localhost:9092"
                               or "kafka-1:9092,kafka-2:9092" for multi-broker.
        """
        self.bootstrap_servers = bootstrap_servers

        # The AdminClient — None until first use (lazy initialization)
        self._admin_client = None

        # Rolling history buffer: {(topic, group): [{"lag": int, "ts": str}, ...]}
        # defaultdict(list) creates an empty list for any new key automatically
        self._lag_history: dict = defaultdict(list)

        # Previous poll's per-topic message counts — used to compute throughput delta
        # {topic_name: total_message_count_at_last_poll}
        self._prev_message_counts: dict = {}

        # Timestamp of the last poll — used to compute elapsed time for throughput
        self._last_poll_time: float = time.time()

    # -------------------------------------------------------------------------
    # Connection management
    # -------------------------------------------------------------------------

    def _get_admin_client(self):
        """
        Return the AdminClient, creating it on first call (lazy initialization).

        kafka-python's KafkaAdminClient connects to the broker when created.
        If the broker is unreachable, this raises an exception which is caught
        by the /api/metrics route and returned as connected=false.
        """
        if self._admin_client is None:
            # Import here so the module loads even without kafka-python installed
            from kafka import KafkaAdminClient

            log.info(f"Connecting to Kafka broker at {self.bootstrap_servers}")

            self._admin_client = KafkaAdminClient(
                bootstrap_servers=self.bootstrap_servers,
                # Client ID appears in Kafka broker logs — makes debugging easier
                client_id="kafka-lag-inspector",
                # How long to wait for the broker to respond (milliseconds)
                request_timeout_ms=10_000,
                # How long to wait for initial connection
                connections_max_idle_ms=30_000,
            )

            log.info("Connected to Kafka broker successfully")

        return self._admin_client

    def _reset_client(self):
        """
        Close and discard the AdminClient so the next call recreates it.

        Called when we get a connection error — allows automatic reconnection
        on the next poll without restarting the Flask process.
        """
        if self._admin_client is not None:
            try:
                self._admin_client.close()
            except Exception:
                pass  # ignore errors on close — we're discarding it anyway
            self._admin_client = None
            log.info("AdminClient reset — will reconnect on next poll")

    # -------------------------------------------------------------------------
    # Core metrics collection
    # -------------------------------------------------------------------------

    def get_all_metrics(self) -> dict:
        """
        Collect all metrics in one call — topics, consumer groups, and summary.

        Called by the /api/metrics Flask route on every frontend poll (every 5s).
        Returns a dict that the frontend can directly use to update the dashboard.

        Returns:
            {
                "topics": [...],           # see _get_topic_metrics()
                "consumer_groups": [...],  # see _get_consumer_group_metrics()
                "summary": {...},          # aggregate stats for metric cards
            }
        """
        try:
            admin = self._get_admin_client()

            # Step 1: Get topic metadata (partition count, replication, message counts)
            topics_data = self._get_topic_metrics(admin)

            # Step 2: Get consumer group lag (the key metric)
            groups_data = self._get_consumer_group_metrics(admin, topics_data)

            # Step 3: Compute summary stats for the top metric cards
            summary = self._compute_summary(topics_data, groups_data)

            return {
                "topics": topics_data,
                "consumer_groups": groups_data,
                "summary": summary,
            }

        except Exception as e:
            # Reset the client so next poll tries a fresh connection
            self._reset_client()
            # Re-raise so the Flask route can handle it and return connected=false
            raise

    def _get_topic_metrics(self, admin) -> list:
        """
        Get metadata for all topics in the cluster.

        Uses AdminClient.list_topics() to get topic names, then
        AdminClient.describe_topics() for partition details.

        For each topic we compute:
        - partition_count: number of partitions (affects parallelism)
        - replication_factor: how many replicas (affects fault tolerance)
        - total_messages: sum of log_end_offset across all partitions
                          (approximation of total messages ever written)
        - messages_per_sec: throughput since last poll
        - is_dlt: whether this is a dead-letter topic (ends in .DLT or .dlt)
        - status: "critical" if DLT has messages, "healthy" otherwise
                  (lag-based status is set later in _get_consumer_group_metrics)
        """
        from kafka import KafkaConsumer   # need Consumer to read end offsets
        from kafka.structs import TopicPartition  # typed (topic, partition) pair

        # List all topic names in the cluster
        # Returns a dict: {topic_name: TopicMetadata}
        cluster_metadata = admin.list_topics()

        # Filter out Kafka's internal topics (start with double underscore)
        # e.g. __consumer_offsets stores all committed offsets — not relevant to display
        topic_names = [
            name for name in cluster_metadata
            if not name.startswith("__")
        ]

        if not topic_names:
            return []

        # Get detailed partition metadata for each topic
        # Returns {topic_name: TopicMetadata with partition list}
        topic_details = admin.describe_topics(topic_names)

        # Create a temporary Consumer to query partition end offsets.
        # The AdminClient doesn't expose end offsets directly — we need a Consumer
        # in "metadata-only" mode (no group, no subscription) for this.
        temp_consumer = KafkaConsumer(
            bootstrap_servers=self.bootstrap_servers,
            # No group_id — we're not actually consuming, just reading offsets
            client_id="kafka-lag-inspector-offset-reader",
        )

        topics_data = []
        now = time.time()
        elapsed = max(now - self._last_poll_time, 0.001)  # avoid division by zero

        for topic_name in topic_names:
            meta = topic_details.get(topic_name)
            if not meta:
                continue

            # Build TopicPartition objects for each partition in this topic
            partitions = [
                TopicPartition(topic_name, p.partition)
                for p in meta.partitions.values()
            ]

            # end_offsets() returns the NEXT offset to be written (i.e. message count)
            # {TopicPartition(topic, partition): offset}
            end_offsets = temp_consumer.end_offsets(partitions)

            # Sum end offsets across all partitions = total messages in topic
            total_messages = sum(end_offsets.values())

            # Compute throughput: messages added since last poll
            prev_count = self._prev_message_counts.get(topic_name, total_messages)
            delta = max(total_messages - prev_count, 0)   # can't go negative
            messages_per_sec = round(delta / elapsed, 1)

            # Store current count for next poll's delta calculation
            self._prev_message_counts[topic_name] = total_messages

            # Dead-letter topic detection — convention: topic name ends in .DLT
            is_dlt = topic_name.upper().endswith(".DLT")

            # DLT topics with messages are always "critical" — ops team should be alerted
            if is_dlt and total_messages > 0:
                status = "critical"
            else:
                status = "healthy"  # may be overridden to "lagging" by consumer group check

            topics_data.append({
                "name": topic_name,
                "partition_count": len(meta.partitions),
                "replication_factor": len(next(iter(meta.partitions.values())).replicas),
                "total_messages": total_messages,
                "messages_per_sec": messages_per_sec,
                "is_dlt": is_dlt,
                "status": status,
                "lag": 0,  # filled in by _get_consumer_group_metrics
            })

        # Close the temporary consumer — releases the broker connection
        temp_consumer.close()

        # Update last poll time AFTER computing all deltas
        self._last_poll_time = now

        # Sort: DLT topics first (critical), then by name alphabetically
        topics_data.sort(key=lambda t: (not t["is_dlt"], t["name"]))

        return topics_data

    def _get_consumer_group_metrics(self, admin, topics_data: list) -> list:
        """
        Compute consumer lag for every consumer group in the cluster.

        LAG FORMULA (per partition):
            lag = log_end_offset - committed_offset

        We aggregate lag across all partitions for each (group, topic) pair.

        Also updates the topics_data list in place — if any group has high lag
        on a topic, the topic's status is updated to "lagging".

        Args:
            admin:       The AdminClient instance
            topics_data: Topic list from _get_topic_metrics() — updated in place

        Returns:
            List of consumer group dicts with lag breakdown per topic
        """
        from kafka import KafkaConsumer
        from kafka.structs import TopicPartition

        # Get all consumer group IDs in the cluster
        # list_consumer_groups() returns [(group_id, protocol_type), ...]
        all_groups_raw = admin.list_consumer_groups()

        # Extract just the group IDs — filter out internal Kafka groups
        group_ids = [
            g[0] for g in all_groups_raw
            if not g[0].startswith("__")
               and g[0] != "kafka-lag-inspector"  # don't monitor ourselves
        ]

        if not group_ids:
            return []

        # list_consumer_group_offsets() returns committed offsets for each group.
        # {group_id: {TopicPartition(topic, partition): OffsetAndMetadata(offset)}}
        committed_offsets = admin.list_consumer_group_offsets(group_ids)

        # Build a lookup: {topic_name: total_end_offset} for lag calculation
        # We'll re-fetch end offsets for just the topics these groups consume
        topics_needed = set()
        for group_id, offsets in committed_offsets.items():
            for tp in offsets.keys():
                topics_needed.add(tp.topic)

        # Fetch end offsets for all relevant partitions
        end_offsets_map = {}
        if topics_needed:
            temp_consumer = KafkaConsumer(
                bootstrap_servers=self.bootstrap_servers,
                client_id="kafka-lag-inspector-group-offset-reader",
            )
            # Get ALL partitions for each topic we care about
            for topic_name in topics_needed:
                partitions_for_topic = temp_consumer.partitions_for_topic(topic_name)
                if partitions_for_topic:
                    tps = [TopicPartition(topic_name, p) for p in partitions_for_topic]
                    end_offsets = temp_consumer.end_offsets(tps)
                    end_offsets_map.update(end_offsets)
            temp_consumer.close()

        # Build a lookup for quick topic status updates
        topic_by_name = {t["name"]: t for t in topics_data}

        # Lag threshold for "lagging" status — configurable via env var
        # Default: any lag > 100 messages marks the topic as lagging
        LAG_WARN_THRESHOLD = int(
            os.environ.get("LAG_WARN_THRESHOLD", "100")
        ) if (import_os := __import__("os")) else 100

        groups_data = []

        for group_id in group_ids:
            offsets = committed_offsets.get(group_id, {})

            if not offsets:
                # Group exists but has no committed offsets — not consuming yet
                groups_data.append({
                    "group_id": group_id,
                    "total_lag": 0,
                    "topics": [],
                    "status": "idle",
                })
                continue

            # Aggregate lag per topic for this group
            # {topic_name: {"lag": total_lag, "committed": total_committed, "end": total_end}}
            per_topic_lag = defaultdict(lambda: {"lag": 0, "committed": 0, "end": 0, "partitions": 0})

            for tp, offset_meta in offsets.items():
                topic = tp.topic
                committed = offset_meta.offset  # the last offset this group confirmed
                end = end_offsets_map.get(tp, committed)  # log end offset for this partition

                # Lag cannot be negative — if end < committed, the topic was truncated
                partition_lag = max(end - committed, 0)

                per_topic_lag[topic]["lag"] += partition_lag
                per_topic_lag[topic]["committed"] += committed
                per_topic_lag[topic]["end"] += end
                per_topic_lag[topic]["partitions"] += 1

            # Total lag across ALL topics this group consumes
            total_lag = sum(v["lag"] for v in per_topic_lag.values())

            # Determine group-level status based on highest lag across its topics
            max_lag = max((v["lag"] for v in per_topic_lag.values()), default=0)
            if max_lag == 0:
                group_status = "healthy"
            elif max_lag < LAG_WARN_THRESHOLD:
                group_status = "healthy"
            else:
                group_status = "lagging"

            # Update topic status if this group has high lag on it
            for topic_name, lag_data in per_topic_lag.items():
                if topic_name in topic_by_name:
                    topic_by_name[topic_name]["lag"] = max(
                        topic_by_name[topic_name]["lag"],  # keep highest lag across groups
                        lag_data["lag"]
                    )
                    # Upgrade topic status to "lagging" if needed
                    if lag_data["lag"] >= LAG_WARN_THRESHOLD:
                        if topic_by_name[topic_name]["status"] != "critical":
                            topic_by_name[topic_name]["status"] = "lagging"

            # Record this data point in the lag history for the sparkline chart
            for topic_name, lag_data in per_topic_lag.items():
                history_key = f"{topic_name}::{group_id}"
                history_entry = {
                    "lag": lag_data["lag"],
                    "ts": datetime.utcnow().isoformat() + "Z",
                }
                self._lag_history[history_key].append(history_entry)
                # Keep only the last MAX_HISTORY_LENGTH entries
                if len(self._lag_history[history_key]) > self.MAX_HISTORY_LENGTH:
                    self._lag_history[history_key].pop(0)  # remove oldest entry

            groups_data.append({
                "group_id": group_id,
                "total_lag": total_lag,
                "status": group_status,
                "topics": [
                    {
                        "topic": topic_name,
                        "lag": lag_data["lag"],
                        "committed_offset": lag_data["committed"],
                        "log_end_offset": lag_data["end"],
                        "partition_count": lag_data["partitions"],
                    }
                    for topic_name, lag_data in per_topic_lag.items()
                ],
            })

        # Sort groups: lagging first, then by total lag descending
        groups_data.sort(key=lambda g: (g["status"] != "lagging", -g["total_lag"]))

        return groups_data

    def _compute_summary(self, topics_data: list, groups_data: list) -> dict:
        """
        Compute aggregate stats for the four metric cards at the top of the dashboard.

        Returns:
            {
                "total_topics":          int — number of non-internal topics
                "total_consumer_groups": int — number of active consumer groups
                "total_lag":             int — sum of all lag across all groups
                "messages_per_sec":      float — total throughput across all topics
                "warning_count":         int — topics in "lagging" or "critical" state
            }
        """
        total_lag = sum(g["total_lag"] for g in groups_data)
        total_mps = sum(t["messages_per_sec"] for t in topics_data)
        warning_count = sum(
            1 for t in topics_data
            if t["status"] in ("lagging", "critical")
        )

        return {
            "total_topics": len(topics_data),
            "total_consumer_groups": len(groups_data),
            "total_lag": total_lag,
            "messages_per_sec": round(total_mps, 1),
            "warning_count": warning_count,
        }

    # -------------------------------------------------------------------------
    # Lag history (for sparkline charts)
    # -------------------------------------------------------------------------

    def get_lag_history(self, topic: str, group: str) -> list:
        """
        Return the lag history for a specific (topic, consumer_group) pair.

        Used by the /api/history/<topic>/<group> endpoint.

        Args:
            topic: Kafka topic name
            group: Consumer group ID

        Returns:
            List of {"lag": int, "ts": str} dicts, oldest first,
            up to MAX_HISTORY_LENGTH entries.
        """
        history_key = f"{topic}::{group}"
        return self._lag_history.get(history_key, [])
