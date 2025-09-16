package com.nahusha.footballdata.crawler.controller;

import com.nahusha.footballdata.crawler.entity.Player;
import com.nahusha.footballdata.crawler.repository.PlayerRepository;
import com.nahusha.footballdata.crawler.service.CrawlerSchedulerService;
import com.nahusha.footballdata.crawler.service.FootballCrawlerService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/crawler")
@RequiredArgsConstructor
@Slf4j
public class CrawlerController {

    private final FootballCrawlerService crawlerService;
    private final CrawlerSchedulerService schedulerService;
    private final PlayerRepository playerRepository;

    @PostMapping("/crawl/{league}")
    public ResponseEntity<Map<String, String>> crawlLeague(@PathVariable String league) {
        log.info("Manual crawl triggered for league: {}", league);

        crawlerService.crawlLeague(league)
                .subscribe(
                        event -> log.debug("Processed player: {}", event.getName()),
                        error -> log.error("Crawl error", error),
                        () -> log.info("Crawl completed for: {}", league)
                );

        return ResponseEntity.ok(Map.of(
                "status", "started",
                "league", league,
                "message", "Crawl initiated successfully"
        ));
    }

    @PostMapping("/crawl/all")
    public ResponseEntity<Map<String, String>> crawlAllLeagues() {
        log.info("Manual crawl triggered for all leagues");
        schedulerService.triggerManualCrawl("all");

        return ResponseEntity.ok(Map.of(
                "status", "started",
                "message", "Full crawl initiated for all leagues"
        ));
    }

    @GetMapping("/stats")
    public ResponseEntity<Map<String, Object>> getStats() {
        long totalPlayers = playerRepository.count();
        long recentPlayers = playerRepository.countRecentlyCrawled(
                LocalDateTime.now().minusHours(24));

        List<Object[]> leagueStats = playerRepository.countPlayersByLeague();

        return ResponseEntity.ok(Map.of(
                "totalPlayers", totalPlayers,
                "playersLast24Hours", recentPlayers,
                "leagueDistribution", leagueStats,
                "lastUpdated", LocalDateTime.now()
        ));
    }

    @GetMapping("/players")
    public ResponseEntity<List<Player>> getRecentPlayers(
            @RequestParam(defaultValue = "20") int limit) {
        List<Player> players = playerRepository.findAll(
                PageRequest.of(0, limit)).getContent();

        return ResponseEntity.ok(players);
    }

    @GetMapping("/players/league/{league}")
    public ResponseEntity<List<Player>> getPlayersByLeague(@PathVariable String league) {
        List<Player> players = playerRepository.findByLeagueIgnoreCase(league);
        return ResponseEntity.ok(players);
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of(
                "status", "healthy",
                "service", "football-crawler-kafka-stream",
                "timestamp", LocalDateTime.now().toString()
        ));
    }
}

