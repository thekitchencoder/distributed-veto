package com.example.coordinator.model;

import lombok.*;
import java.time.Instant;
import java.util.List;

@Data @NoArgsConstructor @AllArgsConstructor @Builder
public class VetoResult {
    private String prospectId;
    private String finalDecision;
    private String reason;
    private List<VetoResponse> collectedResponses;
    private Instant timestamp;
}
