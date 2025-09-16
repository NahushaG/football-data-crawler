package com.nahusha.footballdata.crawler;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@EnableAsync
@EnableKafka
@EnableKafkaStreams
@EnableJpaRepositories
public class FootballDataCrawlerApplication {

	public static void main(String[] args) {
		SpringApplication.run(FootballDataCrawlerApplication.class, args);
	}

}
