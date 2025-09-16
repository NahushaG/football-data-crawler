package com.nahusha.footballdata.crawler.repository;

import com.nahusha.footballdata.crawler.entity.Player;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

@Repository
public interface PlayerRepository extends JpaRepository<Player, Long> {

    Optional<Player> findByNameAndTeamAndLeague(String name, String team, String league);

    List<Player> findByLeagueIgnoreCase(String league);

    List<Player> findByTeamIgnoreCase(String team);

    @Query("SELECT p FROM Player p WHERE p.lastCrawled < :cutoff ORDER BY p.lastCrawled ASC")
    List<Player> findStaleData(@Param("cutoff") LocalDateTime cutoff);

    @Query("SELECT COUNT(p) FROM Player p WHERE p.lastCrawled > :since")
    Long countRecentlyCrawled(@Param("since") LocalDateTime since);

    @Query("SELECT p.league, COUNT(p) FROM Player p GROUP BY p.league")
    List<Object[]> countPlayersByLeague();
}