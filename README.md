# Veto System - Spring Boot + Kafka Streams + Mongo (Sample)

This repo contains a minimal, multi-service example implementing an event-driven veto system:
- producer-service: REST -> Kafka (`prospects` topic)
- veto-agent-a: consumes `prospects`, produces `veto_responses`
- veto-agent-b: consumes `prospects`, produces `veto_responses`
- coordinator-service: Kafka Streams app that aggregates `veto_responses`, persists `VetoResult` in Mongo, publishes `veto_results`

Included: `docker-compose.yml` to run Kafka (Confluent), Zookeeper, and MongoDB, and the services as Docker images (build from jars).

## Quick start (local)
1. Build jars for each service (requires Maven & JDK 17+):
   ```bash
   cd producer-service && mvn clean package -DskipTests && cd ..
   cd veto-agent-a && mvn clean package -DskipTests && cd ..
   cd veto-agent-b && mvn clean package -DskipTests && cd ..
   cd coordinator-service && mvn clean package -DskipTests && cd ..
   ```

2. Start infra & services:
   ```bash
   docker-compose up --build
   ```

3. Send a prospect:
   ```bash
   curl -X POST http://localhost:8081/prospects -H "Content-Type: application/json" -d '{"id":"p1","payload":{"email":"alice@example.com","amount":10}}'
   ```
