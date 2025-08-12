package com.example.vetoagent.model;

import lombok.*;
import java.time.Instant;
import java.util.Map;

@Data @NoArgsConstructor @AllArgsConstructor @Builder
public class Prospect {
    private String id;
    private Instant timestamp;
    private Map<String,Object> payload;
}
