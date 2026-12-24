# Environment setup

Needs: Podman (or Docker), Java 17+, Maven 3.9+.

## Start

```powershell
cd confluent/cert-training/environment
podman compose up -d
podman ps          # kafka-1, kafka-2, kafka-3, kafdrop should be Up
```

* Kafdrop (web UI): http://localhost:9000
* From your machine: `localhost:19092`, `localhost:29092`, `localhost:39092` (see `config/local.properties`)
* From inside a container: `kafka-1:29092`

Wait about 20 seconds after startup before the first command.

## Run Kafka CLI tools

The tools are inside the broker containers:

```powershell
podman exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --list
```

## Check it works

```powershell
podman exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --create --topic smoke-test --partitions 3 --replication-factor 3
podman exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --describe --topic smoke-test
podman exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --delete --topic smoke-test
```

`--describe` should show 3 partitions, each with `Replicas` and `Isr` listing all three brokers.

## Reset or stop

```powershell
podman compose down      # stop and remove the containers; topics and data are gone too
```

Data is stored inside the containers only, so `down` followed by `up -d` gives a clean cluster.

## Troubleshooting

* **A broker stays down after a lab:** `podman start kafka-3`, then wait about 20 seconds.
* **Two brokers were stopped and commands hang:** the controller quorum needs 2 of 3 nodes. Start the missing one.
* **Java client can't connect:** use the `localhost:` ports, not `kafka-1:29092`. The container host names only resolve inside the container network.
