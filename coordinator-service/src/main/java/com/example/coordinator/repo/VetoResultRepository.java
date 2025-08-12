package com.example.coordinator.repo;

import org.springframework.data.mongodb.repository.MongoRepository;
import com.example.coordinator.model.VetoResult;

public interface VetoResultRepository extends MongoRepository<VetoResult, String> {}
