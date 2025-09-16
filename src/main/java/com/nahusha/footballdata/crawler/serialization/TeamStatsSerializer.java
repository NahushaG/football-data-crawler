package com.nahusha.footballdata.crawler.serialization;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nahusha.footballdata.crawler.model.TeamStats;
import org.apache.kafka.common.serialization.Serializer;

import java.io.IOException;

public class TeamStatsSerializer implements Serializer<TeamStats> {
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public byte[] serialize(String topic, TeamStats data) {
        try {
            return objectMapper.writeValueAsBytes(data);
        } catch (IOException e) {
            throw new RuntimeException("Error serializing TeamStats", e);
        }
    }
}
