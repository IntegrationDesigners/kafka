# Module 03: Kafka Connect (planned)

**Exam topics:** standalone vs distributed mode, workers and tasks, source and sink connectors, converters, Single Message Transforms (SMTs), error handling and the dead letter queue, the Connect REST API, internal topics.

| Lab | Level | Idea |
|---|---|---|
| 01 | 1 | Run a file or JDBC source connector and watch the topic fill |
| 02 | 2 | Configure a sink connector with a converter and an SMT |
| 03 | 3 | Break the data on purpose and route bad records to a DLQ |

Needs a self-managed Connect worker (to be added to `environment/docker-compose.yml`). On Cloud the same labs use fully managed connectors, so the worker topics are covered in the local track only.
