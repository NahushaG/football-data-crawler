package com.nahusha.footballdata.crawler.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@RequiredArgsConstructor
@Slf4j
public class CrawlerSchedulerService {

    private final FootballCrawlerService crawlerService;
    private final List<String> leagues = List.of(
            "premier-league", "la-liga", "bundesliga", "serie-a", "ligue-1"
    );

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        log.info("Football Crawler Kafka Stream Application started successfully");
        // Optionally start an initial crawl
        // scheduleInitialCrawl();
    }

    // Run daily at 2 AM
    @Scheduled(cron = "0 0 2 * * ?")
    public void scheduleDailyCrawl() {
        log.info("Starting scheduled daily crawl for all leagues");
        crawlAllLeagues();
    }

    // Run every 6 hours for Premier League (most active league)
    @Scheduled(fixedRate = 21600000) // 6 hours in milliseconds
    public void scheduleFrequentPremierLeagueCrawl() {
        log.info("Starting frequent Premier League crawl");
        crawlerService.crawlLeague("premier-league")
                .doOnComplete(() -> log.info("Completed frequent Premier League crawl"))
                .doOnError(error -> log.error("Error in frequent crawl", error))
                .subscribe();
    }

    // Run weekly full data refresh
    @Scheduled(cron = "0 0 1 * * SUN") // Sunday at 1 AM
    public void scheduleWeeklyFullRefresh() {
        log.info("Starting weekly full data refresh");
        crawlAllLeagues();
    }

    private void crawlAllLeagues() {
        leagues.forEach(league -> {
            crawlerService.crawlLeague(league)
                    .doOnComplete(() -> log.info("Completed crawl for league: {}", league))
                    .doOnError(error -> log.error("Error crawling league: {}", league, error))
                    .subscribe();

            // Add delay between leagues to be respectful to the source
            try {
                Thread.sleep(30000); // 30 seconds delay
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Crawl scheduling interrupted");

            }
        });
    }

    public void triggerManualCrawl(String league) {
        if ("all".equalsIgnoreCase(league)) {
           leagues.forEach(l ->
                    crawlerService.crawlLeague(l)
                            .doOnComplete(() -> log.info("Manual crawl completed for: {}", l))
                            .doOnError(error -> log.error("Manual crawl error for: {}", l, error))
                            .subscribe()
            );
        } else {
            log.info("Triggering manual crawl for league: {}", league);
            crawlerService.crawlLeague(league)
                    .doOnComplete(() -> log.info("Manual crawl completed for: {}", league))
                    .doOnError(error -> log.error("Manual crawl error for: {}", league, error))
                    .subscribe();
        }
    }
}
