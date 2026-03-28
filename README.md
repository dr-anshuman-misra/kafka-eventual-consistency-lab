# Kafka Eventual Consistency Lab

A minimal experiment to observe eventual consistency using Kafka.

## Idea

The topic is created with multiple partitions.

Producers generate concurrent updates to a replicated variable, and consumers apply these updates independently.

Kafka guarantees total order within a partition, but not across partitions.  
When the number of partitions > 1, different consumers may observe updates in different orders.

In the absence of this enforcement layer, replicas are likely to converge to different values.

At the end of execution, all nodes converge to the same value of the variable.

The enforcement is achieved with O(1) space, time, and message overhead.

## Components

- start_cluster.sh — starts a 3-broker Kafka cluster (KRaft mode)
- CreateTopic.java — resets cluster topics and creates the experiment topic
- EventualConsistencyEnforcer.java — runs the experiment (producers + consumers)

## Notes

- Output is intentionally raw (no post-processing or checker)
- Designed to expose behavior, not hide it
- Minimal setup, no external dependencies beyond Kafka
