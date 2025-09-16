package com.nahusha.footballdata.crawler.service;


import com.nahusha.footballdata.crawler.dto.CrawlJobEventDto;
import com.nahusha.footballdata.crawler.dto.PlayerEventDto;
import com.nahusha.footballdata.crawler.entity.Player;
import com.nahusha.footballdata.crawler.util.Transformer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Comment;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.select.Elements;
import org.openqa.selenium.WebDriver;
import org.openqa.selenium.chrome.ChromeDriver;
import org.openqa.selenium.chrome.ChromeOptions;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

@Service
@RequiredArgsConstructor
@Slf4j
public class FootballCrawlerService {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${crawler.kafka.topics.raw-player-data}")
    private String rawPlayerDataTopic;

    @Value("${crawler.kafka.topics.crawl-events}")
    private String crawlEventsTopic;

    @Value("${crawler.selenium.delay-between-requests:2000}")
    private long delayBetweenRequests;

    @Value("${crawler.selenium.timeout:30000}")
    private int requestTimeout;

    private final Map<String, String> leagueUrls = Map.of(
            "premier-league", "https://fbref.com/en/comps/9/stats/Premier-League-Stats",
            "la-liga", "https://fbref.com/en/comps/12/stats/La-Liga-Stats",
            "bundesliga", "https://fbref.com/en/comps/20/stats/Bundesliga-Stats",
            "serie-a", "https://fbref.com/en/comps/11/stats/Serie-A-Stats",
            "ligue-1", "https://fbref.com/en/comps/13/stats/Ligue-1-Stats"
    );

    public Flux<PlayerEventDto> crawlLeague(String league) {
        String jobId = UUID.randomUUID().toString();
        LocalDateTime startTime = LocalDateTime.now();

        // Send crawl started event
        sendCrawlEvent(CrawlJobEventDto.builder()
                .jobId(jobId)
                .status("STARTED")
                .league(league)
                .startTime(startTime)
                .build());

        return crawlLeagueData(league, jobId)
                .doOnComplete(() -> sendCrawlEvent(CrawlJobEventDto.builder()
                        .jobId(jobId)
                        .status("COMPLETED")
                        .league(league)
                        .startTime(startTime)
                        .endTime(LocalDateTime.now())
                        .build()))
                .doOnError(error -> sendCrawlEvent(CrawlJobEventDto.builder()
                        .jobId(jobId)
                        .status("FAILED")
                        .league(league)
                        .startTime(startTime)
                        .endTime(LocalDateTime.now())
                        .errorMessage(error.getMessage())
                        .build()));
    }

    private Flux<PlayerEventDto> crawlLeagueData(String league, String jobId) {
        String url = leagueUrls.get(league.toLowerCase());
        if (url == null) {
            return Flux.error(new IllegalArgumentException("Unknown league: " + league));
        }

        AtomicInteger playerCount = new AtomicInteger(0);

        return Mono.fromCallable(() -> fetchAndParseHtml(url))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMapMany(doc -> parsePlayersFromHtml(doc, league))
                .delayElements(Duration.ofMillis(100)) // Throttle processing
                .map(player -> {
                    PlayerEventDto event = createPlayerEvent(player, "CREATED");

                    // Send to Kafka
                    sendPlayerEvent(event);

                    log.debug("Crawled player: {} from {}", player.getName(), league);
                    playerCount.incrementAndGet();

                    return event;
                })
                .doOnComplete(() -> log.info("Completed crawling {} players from {}",
                        playerCount.get(), league));
    }

    private Document fetchAndParseHtml(String url) throws Exception {
        log.debug("Fetching data from: {}", url);

        if (url.contains("fbref.com")) {
            // Use Selenium only for fbref
            ChromeOptions options = new ChromeOptions();
            options.addArguments("--headless");
            options.addArguments("--disable-gpu");
            options.addArguments("--window-size=1920,1080");
            options.addArguments("--no-sandbox"); // if running on Linux server

            WebDriver driver = new ChromeDriver(options);
            try {
                driver.get(url);
                Thread.sleep(2000); // wait for page to load fully
                String pageSource = driver.getPageSource();
                return Jsoup.parse(pageSource); // reuse your existing Jsoup parsing
            } finally {
                driver.quit();
            }
        } else {
            // fallback to original Jsoup logic for other sites
            return Jsoup.connect(url)
                    .timeout(requestTimeout)
                    .userAgent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")
                    .get();
        }
    }


    private Flux<Player> parsePlayersFromHtml(Document doc, String league) {
        Element table = doc.selectFirst("table#stats_standard");
        if (table == null) {
            //If table commented then fetch from commented element if present
            table = fetchFromCommentedElement(doc);
            if (table == null) {
                return Flux.empty();
            }
        }

        Elements rows = table.select("tbody tr");

        return Flux.fromIterable(rows)
                .filter(row -> !row.hasClass("spacer") && !row.hasClass("thead"))
                .map(row -> row.select("td"))
                .filter(cells -> cells.size() >= 10)
                .mapNotNull(cells -> parsePlayerFromCells(cells, league))
                .filter(player -> player.getName() != null && !player.getName().isEmpty());
    }

    private Element fetchFromCommentedElement(Document doc) {
        for (org.jsoup.nodes.Node node : Objects.requireNonNull(doc.select("div#all_stats_standard").first()).childNodes()) {
            if (node.nodeName().equals("#comment")) {
                // Strip the comment markers <!-- and -->
                String commentHtml = ((Comment) node).getData();

                // Parse the actual HTML content of the comment
                Document commentDoc = Jsoup.parse(commentHtml);
                Element table = commentDoc.selectFirst("table#stats_standard");
                if (table != null) {
                    return table;
                }
            }
        }
        return null;
    }

    private Player parsePlayerFromCells(Elements cells, String league) {
        try {
            return Player.builder()
                    .name(cleanText(cells.get(0)))
                    .nationality(extractNationality(cells.get(1).text()))
                    .position(cleanText(cells.get(2)))
                    .team(cleanText(cells.get(3)))
                    .league(league)
                    .age(Optional.of(cells.get(4).text())
                            .map(Objects::toString)
                            .map(s -> s.split("-")[0])
                            .map(Integer::parseInt)
                            .orElse(null))
                    .appearances(parseInteger(cells.get(5).text()))
                    .minutesPlayed(parseInteger(cells.get(6).text().replace(",", "")))
                    .goals(parseInteger(cells.get(7).text()))
                    .assists(parseInteger(cells.get(8).text()))
                    .yellowCards(cells.size() > 20 ? parseInteger(cells.get(20).text()) : 0)
                    .redCards(cells.size() > 21 ? parseInteger(cells.get(21).text()) : 0)
                    .dataSource("fbref")
                    .lastCrawled(LocalDateTime.now())
                    .build();
        } catch (Exception e) {
            log.warn("Error parsing player data: {}", e.getMessage());
            return null;
        }
    }


    private PlayerEventDto createPlayerEvent(Player player, String eventType) {
        return PlayerEventDto.builder()
                .eventId(UUID.randomUUID().toString())
                .eventType(eventType)
                .playerId(Transformer.generatePlayerId(player.getName(),
                        player.getNationality(),
                        player.getLeague(),
                        player.getTeam(),
                        player.getPosition()))
                .name(player.getName())
                .team(player.getTeam())
                .position(player.getPosition())
                .league(player.getLeague())
                .age(player.getAge())
                .goals(player.getGoals())
                .assists(player.getAssists())
                .appearances(player.getAppearances())
                .nationality(player.getNationality())
                .marketValue(player.getMarketValue())
                .yellowCards(player.getYellowCards())
                .redCards(player.getRedCards())
                .rating(player.getRating())
                .season(player.getSeason())
                .minutesPlayed(player.getMinutesPlayed())
                .dataSource(player.getDataSource())
                .crawledAt(LocalDateTime.now())
                .build();
    }

    private void sendPlayerEvent(PlayerEventDto event) {
        try {
            var avroPlayerEvent = Transformer.toAvroPlayerEvent(event);
            kafkaTemplate.send(rawPlayerDataTopic, event.getName(), avroPlayerEvent)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("Failed to send player event to Kafka: {}", ex.getMessage());
                        } else {
                            log.trace("Player event sent successfully: {}", event.getName());
                        }
                    });
        } catch (Exception e) {
            log.error("Error sending player event to Kafka", e);
        }
    }

    private void sendCrawlEvent(CrawlJobEventDto event) {
        try {
            var avroEvent = Transformer.toAvroJobEvent(event);
            kafkaTemplate.send(crawlEventsTopic, event.getJobId(), avroEvent)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("Failed to send crawl event to Kafka: {}", ex.getMessage());
                        } else {
                            log.debug("Crawl event sent: {}", event.getStatus());
                        }
                    });
        } catch (Exception e) {
            log.error("Error sending crawl event to Kafka", e);
        }
    }

    // Utility methods
    private String cleanText(Element element) {
        return element != null ? element.text().trim() : "";
    }

    private String extractNationality(String text) {
        return text.replaceAll("[^a-zA-Z\\s]", "").trim();
    }

    private Integer parseInteger(String value) {
        try {
            String cleaned = value.replaceAll("[^0-9]", "");
            return cleaned.isEmpty() ? 0 : Integer.parseInt(cleaned);
        } catch (NumberFormatException e) {
            return 0;
        }
    }


}

