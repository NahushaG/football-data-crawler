package com.nahusha.footballdata.crawler.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CrawlJobEventDto {

    private String jobId;
    private String status; // STARTED, COMPLETED, FAILED
    private String league;
    private String team;
    private Integer totalPlayersFound;
    private Integer newPlayers;
    private Integer updatedPlayers;
    private String errorMessage;

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime startTime;

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime endTime;

    private Long durationMillis;
}
