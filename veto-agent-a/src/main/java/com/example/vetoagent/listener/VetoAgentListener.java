package com.example.vetoagent.listener;

import org.springframework.stereotype.Component;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import lombok.RequiredArgsConstructor;
import java.time.Instant;
import java.util.Map;
import com.example.vetoagent.model.Prospect;
import com.example.vetoagent.model.VetoResponse;

@Component
@RequiredArgsConstructor
public class VetoAgentListener {
    private final KafkaTemplate<String, VetoResponse> kafkaTemplate;

    @KafkaListener(topics = "prospects", groupId = "veto-agent-a")
    public void onProspect(Prospect p) {
        Map<String,Object> payload = p.getPayload();
        boolean veto = false;
        String reason = "OK";
        if (payload != null) {
            Object b = payload.get("block");
            if (b != null && Boolean.parseBoolean(b.toString())) { veto = true; reason = "BLOCK_FLAG"; }
            else if (payload.get("email") != null && payload.get("email").toString().endsWith("@fraud.com")) { veto = true; reason = "BLACKLIST_EMAIL"; }
        }

        VetoResponse r = VetoResponse.builder()
            .prospectId(p.getId())
            .agentId("veto-agent-a")
            .decision(veto ? "VETO" : "NO_VETO")
            .reasonCode(reason)
            .priority(50)
            .timestamp(Instant.now())
            .build();

        kafkaTemplate.send("veto_responses", p.getId(), r);
    }
}
