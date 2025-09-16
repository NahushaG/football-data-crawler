package com.nahusha.footballdata.crawler.serialization;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.nahusha.footballdata.crawler.dto.PlayerEventDto;
import org.apache.kafka.common.serialization.Deserializer;

import java.io.IOException;

public class PlayerEventDeserializer implements Deserializer<PlayerEventDto> {
    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

    @Override
    public PlayerEventDto deserialize(String topic, byte[] data) {
        try {
            return objectMapper.readValue(data, PlayerEventDto.class);
        } catch (IOException e) {
            throw new RuntimeException("Error deserializing PlayerEventDto", e);
        }
    }
}
