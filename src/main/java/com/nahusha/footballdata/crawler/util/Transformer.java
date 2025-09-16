package com.nahusha.footballdata.crawler.util;

import com.nahusha.footballdata.crawler.avro.TeamStats;
import com.nahusha.footballdata.crawler.dto.CrawlJobEvent;
import com.nahusha.footballdata.crawler.dto.CrawlJobEventDto;
import com.nahusha.footballdata.crawler.dto.PlayerEvent;
import com.nahusha.footballdata.crawler.dto.PlayerEventDto;
import com.nahusha.footballdata.crawler.entity.Player;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.UUID;

public class Transformer {
    public static CrawlJobEvent toAvroJobEvent(CrawlJobEventDto dto) {
        return CrawlJobEvent.newBuilder()
                .setJobId(dto.getJobId())
                .setStatus(dto.getStatus())
                .setLeague(dto.getLeague())
                .setTeam(dto.getTeam())
                .setTotalPlayersFound(dto.getTotalPlayersFound() != null ? dto.getTotalPlayersFound() : 0)
                .setNewPlayers(dto.getNewPlayers() != null ? dto.getNewPlayers() : 0)
                .setUpdatedPlayers(dto.getUpdatedPlayers() != null ? dto.getUpdatedPlayers() : 0)
                .setErrorMessage(dto.getErrorMessage())
                .setStartTime(toInstant(dto.getStartTime()))
                .setEndTime(toInstant(dto.getEndTime()))
                .setDurationMillis(dto.getDurationMillis() != null ? dto.getDurationMillis() : 0L)
                .build();
    }

    public static PlayerEvent toAvroPlayerEvent(PlayerEventDto dto) {
        return PlayerEvent.newBuilder()
                .setEventId(dto.getEventId())
                .setEventType(dto.getEventType())
                .setPlayerId(dto.getPlayerId())
                .setName(dto.getName())
                .setTeam(dto.getTeam())
                .setPosition(dto.getPosition())
                .setLeague(dto.getLeague())
                .setAge(dto.getAge() != null ? dto.getAge() : 0)
                .setGoals(dto.getGoals() != null ? dto.getGoals() : 0)
                .setAssists(dto.getAssists() != null ? dto.getAssists() : 0)
                .setAppearances(dto.getAppearances() != null ? dto.getAppearances() : 0)
                .setNationality(dto.getNationality())
                .setMarketValue(dto.getMarketValue() != null ? dto.getMarketValue() : 0.0)
                .setYellowCards(dto.getYellowCards() != null ? dto.getYellowCards() : 0)
                .setRedCards(dto.getRedCards() != null ? dto.getRedCards() : 0)
                .setRating(dto.getRating() != null ? dto.getRating() : 0.0)
                .setSeason(dto.getSeason())
                .setMinutesPlayed(dto.getMinutesPlayed() != null ? dto.getMinutesPlayed() : 0)
                .setDataSource(dto.getDataSource())
                .setCrawledAt(toInstant(dto.getCrawledAt()))
                .setProcessedAt(toInstant(dto.getProcessedAt()))
                .build();
    }

    public static PlayerEventDto fromAvroPlayerEvent(PlayerEvent avro) {
        return PlayerEventDto.builder()
                .eventId(avro.getEventId().toString())
                .eventType(avro.getEventType().toString())
                .playerId(avro.getPlayerId() != null ? avro.getPlayerId().toString() :
                        Transformer.generatePlayerId(avro.getName().toString(),
                                avro.getNationality().toString(),
                                avro.getLeague().toString(),
                                avro.getTeam().toString(),
                                avro.getPosition().toString()))
                .name(avro.getName().toString())
                .team(avro.getTeam().toString())
                .position(avro.getPosition().toString())
                .league(avro.getLeague().toString())
                .age(avro.getAge())
                .goals(avro.getGoals())
                .assists(avro.getAssists())
                .appearances(avro.getAppearances())
                .nationality(avro.getNationality().toString())
                .marketValue(avro.getMarketValue())
                .yellowCards(avro.getYellowCards())
                .redCards(avro.getRedCards())
                .rating(avro.getRating())
                .season(avro.getSeason().toString())
                .minutesPlayed(avro.getMinutesPlayed())
                .dataSource(avro.getDataSource().toString())
                .crawledAt(toLocalDateTime(avro.getCrawledAt()))
                .processedAt(toLocalDateTime(avro.getProcessedAt()))
                .build();
    }

    public static TeamStats addPlayer(
            TeamStats stats,
            PlayerEvent player) {

        if (stats.getTeamName() == null) {
            stats.setTeamName(player.getTeam());
            stats.setLeague(player.getLeague());
        }

        stats.setTotalPlayers(stats.getTotalPlayers() + 1);
        stats.setTotalGoals(stats.getTotalGoals() + (player.getGoals() != null ? player.getGoals() : 0));
        stats.setTotalAssists(stats.getTotalAssists() + (player.getAssists() != null ? player.getAssists() : 0));
        stats.setTotalAppearances(stats.getTotalAppearances() + (player.getAppearances() != null ? player.getAppearances() : 0));
        stats.setTotalMarketValue(stats.getTotalMarketValue() + (player.getMarketValue() != null ? player.getMarketValue() : 0));

        if (player.getAge() != null) {
            double currentTotal = stats.getAverageAge() * (stats.getTotalPlayers() - 1);
            stats.setAverageAge((currentTotal + player.getAge()) / stats.getTotalPlayers());
        }

        if (stats.getPlayerNames() == null) {
            stats.setPlayerNames(new ArrayList<>());
        }


        if (player.getName() != null && !stats.getPlayerNames().contains(player.getName())) {
            stats.getPlayerNames().add(player.getName());
        }

        return stats;
    }

    public static CrawlJobEventDto fromAvroJobEvent(CrawlJobEvent avro) {
        return CrawlJobEventDto.builder()
                .jobId(avro.getJobId().toString())
                .status(avro.getStatus().toString())
                .league(avro.getLeague().toString())
                .team(avro.getTeam().toString())
                .totalPlayersFound(avro.getTotalPlayersFound())
                .newPlayers(avro.getNewPlayers())
                .updatedPlayers(avro.getUpdatedPlayers())
                .errorMessage(avro.getErrorMessage().toString())
                .startTime(toLocalDateTime(avro.getStartTime()))
                .endTime(toLocalDateTime(avro.getEndTime()))
                .durationMillis(avro.getDurationMillis())
                .build();
    }

    public static String generatePlayerId(String playerName,
                                          String nationality,
                                          String league,
                                          String playerTeam,
                                          String position) {
        String keySource = playerName +
                playerTeam +
                nationality +
                league +
                position;

        return UUID.nameUUIDFromBytes(keySource.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private static LocalDateTime toLocalDateTime(Instant instant) {
        return instant != null ? LocalDateTime.ofInstant(instant, ZoneId.systemDefault()) : null;
    }

    private static Instant toInstant(LocalDateTime ldt) {
        if (ldt == null) {
            return null;
        }
        return ldt.atZone(ZoneId.systemDefault()).toInstant();
    }

    public static TeamStats mergeTeamStats(TeamStats s1, TeamStats s2) {
        s1.setTotalGoals(s1.getTotalGoals() + s2.getTotalGoals());
        s1.setTotalAssists(s1.getTotalAssists() + s2.getTotalAssists());
        s1.setTotalAppearances(s1.getTotalAppearances() + s2.getTotalAppearances());
        // Merge other numeric fields similarly
        return s1;
    }

    public static PlayerEvent toAvroPlayerEvent(Player player) {
        return PlayerEvent.newBuilder()
                .setName(player.getName())
                .setTeam(player.getTeam())
                .setLeague(player.getLeague())
                .setPosition(player.getPosition())
                .setAge(player.getAge() != null ? player.getAge() : 0)
                .setGoals(player.getGoals() != null ? player.getGoals() : 0)
                .setAssists(player.getAssists() != null ? player.getAssists() : 0)
                .setAppearances(player.getAppearances() != null ? player.getAppearances() : 0)
                .setNationality(player.getNationality())
                .setMarketValue(player.getMarketValue())
                .setYellowCards(player.getYellowCards())
                .setRedCards(player.getRedCards())
                .setRating(player.getRating())
                .setMinutesPlayed(player.getMinutesPlayed())
                .setDataSource(player.getDataSource())
                .setCrawledAt(Instant.ofEpochSecond(Instant.now().toEpochMilli()))
                .setProcessedAt(Instant.ofEpochSecond(Instant.now().toEpochMilli()))
                .build();
    }


}
