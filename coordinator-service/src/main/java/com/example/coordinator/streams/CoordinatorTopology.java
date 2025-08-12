package com.example.coordinator.streams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.StreamsBuilder;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Bean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.support.serializer.JsonSerde;
import java.util.*;
import com.example.coordinator.model.VetoResponse;
import com.example.coordinator.model.VetoResult;
import com.example.coordinator.repo.VetoResultRepository;

@Configuration
public class CoordinatorTopology {

    @Value("${VETO_FINALIZE_TIMEOUT_MS:2000}")
    private long timeoutMs;

    private final VetoResultRepository repo;

    public CoordinatorTopology(VetoResultRepository repo) {
        this.repo = repo;
    }

    @Bean
    public KStream<String, VetoResponse> topology(StreamsBuilder builder) {
        JsonSerde<VetoResponse> vrSerde = new JsonSerde<>(VetoResponse.class);
        KStream<String, VetoResponse> responses = builder.stream("veto_responses", Consumed.with(Serdes.String(), vrSerde));

        KTable<String, Map<String, VetoResponse>> aggregated = responses
            .groupByKey(Grouped.with(Serdes.String(), vrSerde))
            .aggregate(
                HashMap::new,
                (key, value, agg) -> {
                    agg.put(value.getAgentId(), value);
                    return agg;
                },
                Materialized.with(Serdes.String(), new JsonSerde<>(Map.class))
            );

        aggregated.toStream().foreach((prospectId, map) -> {
            boolean hasVeto = map.values().stream().anyMatch(r -> "VETO".equals(r.getDecision()));
            if (hasVeto) {
                Optional<VetoResponse> vr = map.values().stream().filter(r -> "VETO".equals(r.getDecision())).findFirst();
                VetoResult result = VetoResult.builder()
                        .prospectId(prospectId)
                        .finalDecision("VETOED")
                        .reason("VETO by " + vr.map(VetoResponse::getAgentId).orElse("unknown"))
                        .collectedResponses(new ArrayList<>(map.values()))
                        .timestamp(java.time.Instant.now())
                        .build();
                repo.save(result);
            } else {
                // timeout-based finalization would require additional state + punctuation
            }
        });

        return responses;
    }
}
