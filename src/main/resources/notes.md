# Kafka Producer Metadata and Broker Communication Flow

## 1. Initial Connection Using Bootstrap Servers

When a Kafka producer starts, it uses the configured `bootstrap.servers`
to establish the initial connection with the Kafka cluster. The producer
sends a **Metadata Request** to one of these brokers to retrieve cluster
metadata.

## 2. Receiving Cluster Metadata

The broker responds with metadata that includes: - List of all brokers
in the cluster - Topics and their partitions - Leader broker for each
partition - Replica information

This metadata is cached locally by the producer.

## 3. Sending Messages to the Partition Leader

After obtaining the metadata, the producer determines the **leader
broker for the target partition** and sends messages **directly to that
broker**.\
From this point onward, communication happens directly with the relevant
broker rather than the bootstrap servers.

## 4. Periodic Metadata Refresh

Kafka producers periodically refresh cluster metadata to stay updated
with any changes in the cluster (such as leader changes or new topics).

By default:

    metadata.max.age.ms = 300000

This means metadata is refreshed every **5 minutes**.

## 5. Fetching Updated Metadata

During metadata refresh, the producer can request metadata from **any
broker it currently knows in the cluster**, not necessarily the
bootstrap servers.

## 6. Continuation of Normal Operation

Once the metadata cache is updated, the producer continues normal
operation by routing messages to the **current leader brokers for the
relevant partitions**.

------------------------------------------------------------------------

## Key Notes

-   `bootstrap.servers` are used **only for initial cluster discovery**.
-   After metadata is fetched, the producer communicates **directly with
    the broker that is the leader of the partition**.
-   Metadata refresh ensures the producer always has **up‑to‑date
    information about broker leaders and cluster structure**.
