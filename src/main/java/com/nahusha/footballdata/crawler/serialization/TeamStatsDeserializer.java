package com.nahusha.footballdata.crawler.serialization;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nahusha.footballdata.crawler.model.TeamStats;
import org.apache.kafka.common.serialization.Deserializer;

import java.io.IOException;

public class TeamStatsDeserializer implements Deserializer<TeamStats> {
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public TeamStats deserialize(String topic, byte[] data) {
        try {
            return objectMapper.readValue(data, TeamStats.class);
        } catch (IOException e) {
            throw new RuntimeException("Error deserializing TeamStats", e);
        }
    }
}
