# Ride-Sharing System

Real-time driver location streaming using a 3-node ZooKeeper ensemble and a 3-broker Kafka cluster.

This project demonstrates:
- Real-time location updates at scale
- Eventual consistency for location cache updates
- Fault tolerance when one ZooKeeper node fails

## 1. Problem Statement

In a ride-sharing app, driver locations change every few seconds. The system must:
- ingest frequent GPS updates reliably,
- preserve ordering per driver,
- scale consumers horizontally,
- and continue operating even if one coordination node fails.

## 2. Solution Overview

- Producer simulates multiple drivers and publishes updates to Kafka topic `driver-locations`.
- Messages are keyed by `driver_id` to keep per-driver ordering.
- Consumer group reads updates and maintains latest location cache (eventual consistency).
- Kafka data is replicated across 3 brokers.
- ZooKeeper runs as 3-node quorum; if one node fails, the cluster continues.

## 3. Architecture Diagram

```mermaid
flowchart LR
		P[Producer: driver GPS simulator] -->|key=driver_id| T[(Kafka Topic: driver-locations\n128 partitions, RF=3)]
		T --> C1[Consumer Instance 1\nlocation-processor-group]
		T --> C2[Consumer Instance 2\nlocation-processor-group]
		C1 --> CACHE[(Latest Location Cache\nin-memory / optional Redis)]
		C2 --> CACHE
		CACHE --> R[Rider App / WebSocket Push Simulation]

		subgraph K[Kafka Cluster]
			B1[Broker 1 :9092]
			B2[Broker 2 :9093]
			B3[Broker 3 :9094]
		end

		subgraph Z[ZooKeeper Ensemble]
			Z1[ZooKeeper 1 :2181]
			Z2[ZooKeeper 2 :2182]
			Z3[ZooKeeper 3 :2183]
		end

		B1 --- Z1
		B2 --- Z2
		B3 --- Z3
```

## 4. Data Flow Sequence Diagram

```mermaid
sequenceDiagram
		participant D as Driver Simulator (Producer)
		participant K as Kafka (driver-locations)
		participant G as Consumer Group
		participant L as Latest Location Cache
		participant W as WebSocket Push (Simulated)

		loop Every 2s
				D->>K: publish {driver_id, lat, lon, speed, timestamp}
				K->>G: deliver by partition (ordered per driver)
				G->>L: upsert latest location for driver_id
				G->>W: "push update to rider"
		end
```

## 5. Fault Tolerance Diagram (Twist)

```mermaid
flowchart TD
		A[All 3 ZooKeeper nodes healthy] --> B[Stop zookeeper2]
		B --> C[Remaining quorum = 2/3]
		C --> D[Kafka brokers remain available]
		D --> E[Producer continues publishing]
		D --> F[Consumer continues consuming]
		E --> G[No system-wide outage]
		F --> G
		G --> H[Restart zookeeper2 and restore full ensemble]
```

## 6. Project Structure

```text
ride-sharing-kafka/
├── docker-compose.yml
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py
├── consumer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── consumer.py
├── scripts/
│   ├── create_topics.sh
│   ├── simulate_failure.sh
│   ├── run_phase.sh
│   └── phases/
│       ├── 01_validate_docker.sh
│       ├── 02_start_cluster.sh
│       ├── ...
│       └── 13_stop_cluster_and_volumes.sh
├── diagrams/
└── commands.txt
```

## Phase Script Runner (One Command Per Demo Phase)

If you want to explain one phase and execute all commands of that phase at once, use:

```bash
./scripts/run_phase.sh list
./scripts/run_phase.sh 1
./scripts/run_phase.sh 04
./scripts/run_phase.sh 04_create_topics
./scripts/run_phase.sh 10_simulate_zookeeper_failure
```

Notes:
- Run from project root in Git Bash or WSL.
- Phase 7 (`start consumer`) and Phase 8 (`start producer`) are foreground scripts by design, so run them in separate terminals.

## 7. Prerequisites

- Docker Desktop (Windows/macOS) or Docker Engine + Compose plugin
- Python 3.11+ (if running producer/consumer from host)
- Git Bash or WSL on Windows for `.sh` scripts

## 8. Run Guide (Presentation Order)

Use [commands.txt](commands.txt) for the full exact command list with explanations.

Quick flow:
1. `docker info` (verify daemon)
2. `docker compose up -d` (start infra)
3. `docker compose ps` (show health)
4. create topics (`driver-locations`, `ride-requests`, `ride-updates`)
5. build producer and consumer images
6. run consumer, then producer
7. show real-time logs
8. stop one ZooKeeper node and prove system continuity
9. recover node and clean up

## 9. Kafka Topic Design

| Topic | Partitions | Replication Factor | Purpose |
|---|---:|---:|---|
| `driver-locations` | 128 | 3 | high-throughput location events |
| `ride-requests` | 32 | 3 | incoming ride requests |
| `ride-updates` | 32 | 3 | ride state transitions |

Why key by `driver_id`:
- Ordering is guaranteed per key (per driver).
- Different drivers can be processed in parallel across partitions.

## 10. How Eventual Consistency Is Achieved

- Producer writes immutable location events to Kafka.
- Consumers asynchronously read and update latest known location cache.
- A rider may briefly see an older location until the next event is processed.
- This is acceptable and expected in event-driven real-time systems.

## 11. What To Say In Viva / Presentation

Use this short script:

1. "We deployed a distributed Kafka cluster with ZooKeeper quorum (3+3 nodes)."
2. "Each driver event is keyed by driver_id, so ordering is preserved per driver."
3. "Consumer group enables horizontal scaling and load balancing."
4. "Location cache updates are eventually consistent by design."
5. "When we stop one ZooKeeper node, quorum remains 2/3, so the system keeps running."

## 12. Screenshots For Report/Slides

Create these screenshots during your demo and store them under `diagrams/screenshots/`.

| Screenshot | File Name Suggestion | How to capture |
|---|---|---|
| Cluster health | `01-cluster-healthy.png` | run `docker compose ps` |
| Topics created | `02-topics-created.png` | run `kafka-topics --describe` |
| Producer output | `03-producer-stream.png` | running producer terminal |
| Consumer output | `04-consumer-stream.png` | running consumer terminal |
| Consumer group scaling (2 consumers) | `05-consumer-group-scaling.png` | two consumer terminals active |
| Failure simulation command | `06-stop-zookeeper2.png` | run `docker compose stop zookeeper2` |
| System alive after failure | `07-still-processing-after-failure.png` | producer+consumer logs still moving |
| Recovery | `08-recover-zookeeper2.png` | run `docker compose start zookeeper2` |

Optional markdown section for your final report (update image paths after capture):

```md
## Demo Screenshots

![Cluster Healthy](diagrams/screenshots/01-cluster-healthy.png)
![Topics Created](diagrams/screenshots/02-topics-created.png)
![Producer Stream](diagrams/screenshots/03-producer-stream.png)
![Consumer Stream](diagrams/screenshots/04-consumer-stream.png)
![Consumer Group Scaling](diagrams/screenshots/05-consumer-group-scaling.png)
![ZooKeeper Failure](diagrams/screenshots/06-stop-zookeeper2.png)
![Still Processing](diagrams/screenshots/07-still-processing-after-failure.png)
![Recovery](diagrams/screenshots/08-recover-zookeeper2.png)
```

## 13. SET E Requirement Mapping

- Real-time location updates: continuous producer stream
- Eventual consistency: consumer-side asynchronous cache update
- Scalability: partitioned topics + consumer group
- Fault tolerance twist: one ZooKeeper failure tolerated with quorum

## 14. Troubleshooting

### Import error: `Import "kafka" could not be resolved`

Fix:
1. Select project interpreter (`.venv/Scripts/python.exe` on Windows).
2. Install dependency:

```bash
pip install kafka-python==2.0.2
```

3. Verify:

```bash
python -c "from kafka import KafkaProducer; print('ok')"
```

### Docker daemon not running

If `docker info` fails, start Docker Desktop and retry.

### Topic creation timeout from inside Kafka container

Use internal broker listener inside container:

```bash
kafka-topics --bootstrap-server kafka1:19092 ...
```
