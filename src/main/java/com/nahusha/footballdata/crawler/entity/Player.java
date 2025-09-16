package com.nahusha.footballdata.crawler.entity;


import jakarta.persistence.*;
import jakarta.validation.constraints.*;
import lombok.*;
import lombok.experimental.SuperBuilder;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;
import com.fasterxml.jackson.annotation.JsonFormat;

import java.time.LocalDateTime;

@Entity
@Table(name = "players", indexes = {
        @Index(name = "idx_player_name_team_league", columnList = "name,team,league", unique = true),
        @Index(name = "idx_player_league", columnList = "league"),
        @Index(name = "idx_player_team", columnList = "team"),
        @Index(name = "idx_player_position", columnList = "position")
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@SuperBuilder
@EqualsAndHashCode(of = {"name", "team", "league"})
@ToString(exclude = {"version"})
public class Player {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true)
    private String playerId; // stable player identifier generated from crawler

    @NotBlank
    @Size(max = 100)
    @Column(nullable = false, length = 100)
    private String name;

    @Size(max = 100)
    @Column(length = 100)
    private String team;

    @Size(max = 50)
    @Column(length = 50)
    private String position;

    @Size(max = 100)
    @Column(length = 100)
    private String league;

    @Min(15)
    @Max(50)
    private Integer age;

    @Min(0)
    @Builder.Default
    private Integer goals = 0;

    @Min(0)
    @Builder.Default
    private Integer assists = 0;

    @Min(0)
    @Builder.Default
    private Integer appearances = 0;

    @Size(max = 50)
    @Column(length = 50)
    private String nationality;

    @DecimalMin("0.0")
    @Column(name = "market_value")
    @Builder.Default
    private Double marketValue = 0.0;

    @Min(0)
    @Column(name = "yellow_cards")
    @Builder.Default
    private Integer yellowCards = 0;

    @Min(0)
    @Column(name = "red_cards")
    @Builder.Default
    private Integer redCards = 0;

    @DecimalMin("0.0")
    @DecimalMax("10.0")
    @Builder.Default
    private Double rating = 0.0;

    @Size(max = 20)
    @Builder.Default
    private String season = "2024-25";

    @Min(0)
    @Column(name = "minutes_played")
    @Builder.Default
    private Integer minutesPlayed = 0;

    @CreationTimestamp
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    @Column(name = "created_at", updatable = false)
    private LocalDateTime createdAt;

    @UpdateTimestamp
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    @Column(name = "updated_at")
    private LocalDateTime updatedAt;

    @Column(name = "data_source", length = 50)
    private String dataSource;

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    @Column(name = "last_crawled")
    private LocalDateTime lastCrawled;

    @Version
    @Builder.Default
    private Long version = 0L;

    // Business methods
    public void updateLastCrawled() {
        this.lastCrawled = LocalDateTime.now();
    }

    public double getGoalContributions() {
        return (goals != null ? goals : 0) + (assists != null ? assists : 0);
    }

    public boolean isRegular() {
        return appearances != null && appearances >= 15;
    }
}