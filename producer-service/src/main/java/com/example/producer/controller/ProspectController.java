package com.example.producer.controller;

import org.springframework.web.bind.annotation.*;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import com.example.producer.model.Prospect;

@RestController
@RequiredArgsConstructor
public class ProspectController {
    private final KafkaTemplate<String, Prospect> kafkaTemplate;

    @PostMapping("/prospects")
    public Map<String,String> publish(@RequestBody Map<String,Object> payload) {
        String id = UUID.randomUUID().toString();
        Prospect p = Prospect.builder().id(id).timestamp(Instant.now()).payload(payload).build();
        kafkaTemplate.send("prospects", id, p);
        return Map.of("id", id);
    }
}
