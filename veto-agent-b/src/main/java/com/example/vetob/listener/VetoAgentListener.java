package com.example.vetob.listener;

import org.springframework.stereotype.Component;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import lombok.RequiredArgsConstructor;
import java.time.Instant;
import java.util.Map;
import com.example.vetob.model.Prospect;
import com.example.vetob.model.VetoResponse;

@Component
@RequiredArgsConstructor
public class VetoAgentBListener {
    private final KafkaTemplate<String, VetoResponse> kafkaTemplate;

    @KafkaListener(topics = "prospects", groupId = "veto-agent-b")
    public void onProspect(Prospect p) {
        Map<String,Object> payload = p.getPayload();
        boolean veto = false;
        String reason = "OK";
        if (payload != null && payload.get("amount") != null) {
            try { double amount = Double.parseDouble(payload.get("amount").toString()); if (amount > 10000) { veto = true; reason = "HIGH_AMOUNT"; } } catch (Exception e) {}
        }

        VetoResponse r = VetoResponse.builder()
            .prospectId(p.getId())
            .agentId("veto-agent-b")
            .decision(veto ? "VETO" : "NO_VETO")
            .reasonCode(reason)
            .priority(40)
            .timestamp(Instant.now())
            .build();

        kafkaTemplate.send("veto_responses", p.getId(), r);
    }
}
