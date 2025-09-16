package com.nahusha.footballdata.crawler.serialization;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.nahusha.footballdata.crawler.dto.PlayerEventDto;
import org.apache.kafka.common.serialization.Serializer;

import java.io.IOException;

public class PlayerEventSerializer implements Serializer<PlayerEventDto> {
    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

    @Override
    public byte[] serialize(String topic, PlayerEventDto data) {
        try {
            return objectMapper.writeValueAsBytes(data);
        } catch (IOException e) {
            throw new RuntimeException("Error serializing PlayerEventDto", e);
        }
    }
}

