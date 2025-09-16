package com.nahusha.footballdata.crawler.dto;

import lombok.Data;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;
import com.fasterxml.jackson.annotation.JsonFormat;

import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PlayerEventDto {

    private String eventId;
    private String eventType; // CREATED, UPDATED, DELETED
    private String playerId;
    private String name;
    private String team;
    private String position;
    private String league;
    private Integer age;
    private Integer goals;
    private Integer assists;
    private Integer appearances;
    private String nationality;
    private Double marketValue;
    private Integer yellowCards;
    private Integer redCards;
    private Double rating;
    private String season;
    private Integer minutesPlayed;
    private String dataSource;

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime crawledAt;

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime processedAt;
}
