package com.nahusha.footballdata.crawler.model;

import com.nahusha.footballdata.crawler.dto.PlayerEventDto;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.ArrayList;
import java.util.List;

@Data
@NoArgsConstructor
public class TeamStats {

    private String teamName;
    private String league;
    private int totalPlayers = 0;
    private int totalGoals = 0;
    private int totalAssists = 0;
    private int totalAppearances = 0;
    private double averageAge = 0.0;
    private double totalMarketValue = 0.0;
    private List<String> playerNames = new ArrayList<>();

    public TeamStats addPlayer(PlayerEventDto player) {
        if (teamName == null) {
            teamName = player.getTeam();
            league = player.getLeague();
        }

        totalPlayers++;
        totalGoals += (player.getGoals() != null ? player.getGoals() : 0);
        totalAssists += (player.getAssists() != null ? player.getAssists() : 0);
        totalAppearances += (player.getAppearances() != null ? player.getAppearances() : 0);
        totalMarketValue += (player.getMarketValue() != null ? player.getMarketValue() : 0);

        if (player.getAge() != null) {
            double currentTotal = averageAge * (totalPlayers - 1);
            averageAge = (currentTotal + player.getAge()) / totalPlayers;
        }

        if (player.getName() != null && !playerNames.contains(player.getName())) {
            playerNames.add(player.getName());
        }

        return this;
    }

    public double getAverageGoalsPerPlayer() {
        return totalPlayers > 0 ? (double) totalGoals / totalPlayers : 0.0;
    }

    public double getAverageAssistsPerPlayer() {
        return totalPlayers > 0 ? (double) totalAssists / totalPlayers : 0.0;
    }
}
