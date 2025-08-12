package com.example.coordinator.model;

import lombok.*;
import java.time.Instant;

@Data @NoArgsConstructor @AllArgsConstructor @Builder
public class VetoResponse {
    private String prospectId;
    private String agentId;
    private String decision;
    private String reasonCode;
    private Double score;
    private Integer priority;
    private Instant timestamp;
}
