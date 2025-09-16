package com.nahusha.footballdata.crawler.stream;

import com.nahusha.footballdata.crawler.avro.TeamStats;
import com.nahusha.footballdata.crawler.dto.PlayerEvent;
import com.nahusha.footballdata.crawler.util.Transformer;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;

@Component
@Slf4j
public class PlayerDataStreamProcessor {

    @Value("${crawler.kafka.topics.raw-player-data}")
    private String rawPlayerDataTopic;

    @Value("${crawler.kafka.topics.processed-player-data}")
    private String processedPlayerDataTopic;

    @Bean
    public KStream<String, PlayerEvent> playerDataStream(StreamsBuilder streamsBuilder) {

        // 1. Consume raw PlayerEvent stream (Avro)
        KStream<String, PlayerEvent> rawPlayerStream = streamsBuilder
                .stream(rawPlayerDataTopic, Consumed.with(Serdes.String(), playerEventSerde()));

        // 2. Filter invalid players and enrich
        KStream<String, PlayerEvent> enrichedPlayers = rawPlayerStream
                .filter((key, player) -> isValidPlayer(player))
                .mapValues(this::enrichPlayerData);

        // 3. Aggregate team stats
        KGroupedStream<String, PlayerEvent> groupedByTeam = rawPlayerStream
                .filter((key, player) -> isValidPlayer(player))
                .groupBy((key, player) -> player.getTeam().toString(),
                        Grouped.with(Serdes.String(), playerEventSerde()));


        KTable<String, TeamStats> teamStats = groupedByTeam.aggregate(
                TeamStats::new,
                (team, player, stats) -> Transformer.addPlayer(stats,player),
                Materialized.as("team-stats-store")
        );

        teamStats.toStream()
                .to("team-statistics", Produced.with(Serdes.String(), teamStatsSerde()));

        // 4. Deduplicate players by name-team-league
        KStream<String, PlayerEvent> deduplicatedPlayers = enrichedPlayers
                .groupBy((key, player) ->
                                player.getName() + "-" + player.getTeam() + "-" + player.getLeague(),
                        Grouped.with(Serdes.String(), playerEventSerde()))
                .reduce((oldValue, newValue) ->
                                newValue.getCrawledAt().isAfter(oldValue.getCrawledAt()) ? newValue : oldValue,
                        Materialized.as("deduplicated-players"))
                .toStream();

        // 5. Send deduplicated players to processed topic
        deduplicatedPlayers.to(processedPlayerDataTopic,
                Produced.with(Serdes.String(), playerEventSerde()));

        // 6. Branch top performers and young players
        Predicate<String, PlayerEvent> isTopPerformer = (key, player) ->
                (player.getGoals() + player.getAssists()) >= 10;
        Predicate<String, PlayerEvent> isYoungPlayer = (key, player) ->
                player.getAge() != null && player.getAge() < 23;

        KStream<String, PlayerEvent>[] branches = deduplicatedPlayers.branch(isTopPerformer, isYoungPlayer);

        branches[0].mapValues(player -> {
            log.info("Top performer: {} (Goals: {}, Assists: {})",
                    player.getName(), player.getGoals(), player.getAssists());
            return player;
        }).to("top-performers", Produced.with(Serdes.String(), playerEventSerde()));

        branches[1].mapValues(player -> {
            log.info("Young talent: {} (Age: {})", player.getName(), player.getAge());
            return player;
        }).to("young-talents", Produced.with(Serdes.String(), playerEventSerde()));

        return deduplicatedPlayers;
    }

    // Validate player
    private boolean isValidPlayer(PlayerEvent player) {
        return player != null &&
                player.getName() != null && !player.getName().toString().trim().isEmpty() &&
                player.getTeam() != null && !player.getTeam().toString().trim().isEmpty() &&
                player.getLeague() != null && !player.getLeague().toString().trim().isEmpty();
    }

    // Enrich PlayerEvent (default values and processed timestamp)
    private PlayerEvent enrichPlayerData(PlayerEvent player) {
        if (player.getGoals() == null) player.setGoals(0);
        if (player.getAssists() == null) player.setAssists(0);
        if (player.getAppearances() == null) player.setAppearances(0);

        // Avro timestamp fields are usually long epoch millis
        player.setProcessedAt(Instant.ofEpochSecond(Instant.now().toEpochMilli()));
        return player;
    }

    // Serde for PlayerEvent (Avro)
    private Serde<PlayerEvent> playerEventSerde() {
        final SpecificAvroSerde<PlayerEvent> serde = new SpecificAvroSerde<>();
        Map<String, String> config = Map.of("schema.registry.url", "http://localhost:8081");
        serde.configure(config, false); // false = value
        return serde;
    }

    // Serde for TeamStats
    private Serde<TeamStats> teamStatsSerde() {
        final SpecificAvroSerde<TeamStats> serde = new SpecificAvroSerde<>();
        Map<String, String> config = Map.of("schema.registry.url", "http://localhost:8081");
        serde.configure(config, false);
        return serde;
    }
}
