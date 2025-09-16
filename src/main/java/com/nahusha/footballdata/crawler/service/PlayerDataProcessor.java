package com.nahusha.footballdata.crawler.service;

import com.nahusha.footballdata.crawler.avro.TeamStats;
import com.nahusha.footballdata.crawler.dto.CrawlJobEvent;
import com.nahusha.footballdata.crawler.dto.CrawlJobEventDto;
import com.nahusha.footballdata.crawler.dto.PlayerEvent;
import com.nahusha.footballdata.crawler.dto.PlayerEventDto;
import com.nahusha.footballdata.crawler.entity.Player;
import com.nahusha.footballdata.crawler.repository.PlayerRepository;
import com.nahusha.footballdata.crawler.util.Transformer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collector;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class PlayerDataProcessor {

    private final PlayerRepository playerRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    /**
     * Generic Kafka listener for multiple event types
     */
    @KafkaListener(topics = "${crawler.kafka.topics.raw-player-data}", groupId = "${crawler.kafka.group}")
    @Transactional
    public void processEvent(Object event) {

        try {
            if (event instanceof ConsumerRecord<?, ?> record) {
                Object payload = record.value();

                if (payload instanceof PlayerEvent playerEvent) {
                    processPlayerEvent(playerEvent);
                } else if (payload instanceof CrawlJobEvent crawlJobEvent) {
                    processCrawlJobEvent(crawlJobEvent);
                } else {
                    log.warn("Received unknown payload type: {}",
                            payload != null ? payload.getClass().getSimpleName() : "null");
                }
            } else {
                log.warn("Received non-ConsumerRecord event: {}",
                        eventName(event));
            }
        } catch (Exception e) {

            log.error("Error processing event {}: {}",
                    eventName(event),
                    e.getMessage(), e);
            sendToErrorTopic(event, e.getMessage());
        }
    }

    private String eventName(Object event) {
        return Optional.ofNullable(event)
                .map(e -> e.getClass().getSimpleName())
                .orElse("null");
    }

    // ------------------- PLAYER EVENT -------------------
    private void processPlayerEvent(PlayerEvent avro) {
        PlayerEventDto dto = Transformer.fromAvroPlayerEvent(avro);
        log.debug("Processing PlayerEvent [{}] for player: {}", dto.getEventType(), dto.getName());

        switch (dto.getEventType()) {
            case "CREATED", "UPDATED" -> saveOrUpdatePlayer(dto);
            case "DELETED" -> deletePlayer(dto);
            default -> log.warn("Unknown PlayerEvent type: {}", dto.getEventType());
        }

        dto.setProcessedAt(LocalDateTime.now());
        PlayerEvent event = Transformer.toAvroPlayerEvent(dto);
        kafkaTemplate.send("processed-player-data", dto.getName(), event);
    }

    private void saveOrUpdatePlayer(PlayerEventDto dto) {
        Optional<Player> existing = playerRepository.findByNameAndTeamAndLeague(
                dto.getName(), dto.getTeam(), dto.getLeague());

        if (existing.isPresent()) {
            updatePlayerFromEvent(existing.get(), dto);
            playerRepository.save(existing.get());
            log.debug("Updated existing player: {}", dto.getName());
        } else {
            Player newPlayer = createPlayerFromEvent(dto);
            playerRepository.save(newPlayer);
            log.debug("Created new player: {}", dto.getName());
        }
    }

    private void deletePlayer(PlayerEventDto dto) {
        playerRepository.findByNameAndTeamAndLeague(dto.getName(), dto.getTeam(), dto.getLeague())
                .ifPresent(player -> {
                    playerRepository.delete(player);
                    log.debug("Deleted player: {}", dto.getName());
                });
    }

    private Player createPlayerFromEvent(PlayerEventDto dto) {
        return Player.builder()
                .name(dto.getName())
                .playerId(Transformer.generatePlayerId(dto.getName(),
                        dto.getNationality(),
                        dto.getLeague(),
                        dto.getTeam(),
                        dto.getPosition()))
                .team(dto.getTeam())
                .position(dto.getPosition())
                .league(dto.getLeague())
                .age(dto.getAge())
                .goals(dto.getGoals())
                .assists(dto.getAssists())
                .appearances(dto.getAppearances())
                .nationality(dto.getNationality())
                .marketValue(dto.getMarketValue())
                .yellowCards(dto.getYellowCards())
                .redCards(dto.getRedCards())
                .rating(dto.getRating())
                .season(dto.getSeason())
                .minutesPlayed(dto.getMinutesPlayed())
                .dataSource(dto.getDataSource())
                .lastCrawled(dto.getCrawledAt())
                .build();
    }

    private void updatePlayerFromEvent(Player player, PlayerEventDto dto) {
        if (dto.getAge() != null) player.setAge(dto.getAge());
        if (dto.getGoals() != null) player.setGoals(dto.getGoals());
        if (dto.getAssists() != null) player.setAssists(dto.getAssists());
        if (dto.getAppearances() != null) player.setAppearances(dto.getAppearances());
        if (dto.getNationality() != null) player.setNationality(dto.getNationality());
        if (dto.getMarketValue() != null) player.setMarketValue(dto.getMarketValue());
        if (dto.getYellowCards() != null) player.setYellowCards(dto.getYellowCards());
        if (dto.getRedCards() != null) player.setRedCards(dto.getRedCards());
        if (dto.getRating() != null) player.setRating(dto.getRating());
        if (dto.getMinutesPlayed() != null) player.setMinutesPlayed(dto.getMinutesPlayed());
        if (dto.getDataSource() != null) player.setDataSource(dto.getDataSource());
        if (dto.getCrawledAt() != null) player.setLastCrawled(dto.getCrawledAt());
    }

    // ------------------- CRAWL JOB EVENT -------------------
    private void processCrawlJobEvent(CrawlJobEvent avro) {
        CrawlJobEventDto dto = Transformer.fromAvroJobEvent(avro);
        log.debug("Processing CrawlJobEvent [{}] for job: {}", dto.getStatus(), dto.getJobId());

        // Send processed event downstream
        kafkaTemplate.send("processed-crawl-job-data", dto.getJobId(), dto);
    }

    // ------------------- ERROR HANDLING -------------------
    private void sendToErrorTopic(Object event, String errorMessage) {
        try {
            Map<String, Object> payload = Map.of(
                    "eventType", event.getClass().getSimpleName(),
                    "event", event,
                    "error", errorMessage
            );
            String key = event instanceof PlayerEvent pe ? (String) pe.getName() :
                    event instanceof CrawlJobEvent ce ? (String) ce.getJobId() : "unknown";
            kafkaTemplate.send("event-data-errors", key, payload);
        } catch (Exception e) {
            log.error("Failed to send error event to Kafka", e);
        }
    }



    public void computeAndPublishAggregates() {
        // Fetch all players from DB
        var players = playerRepository.findAll();

        // Compute aggregation
        Map<String, TeamStats> statsMap = players.stream()
                .collect(Collectors.groupingBy(
                        Player::getTeam,
                        Collector.of(
                                TeamStats::new,
                                (stats, player) -> Transformer.addPlayer(stats, Transformer.toAvroPlayerEvent(player)),
                                (s1, s2) -> { Transformer.mergeTeamStats(s1, s2); return s1; }
                        )
                ));

        // Publish to Kafka topic
        statsMap.forEach((team, stats) -> {
            kafkaTemplate.send("team-statistics", team, stats);
            log.info("Published aggregated stats for team {}", team);
        });
    }
}
