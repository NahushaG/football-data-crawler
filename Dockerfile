# Use an OpenJDK base image
FROM openjdk:17-jdk-slim

# Set working directory
WORKDIR /app

# Copy jar file (adjust name if different)
COPY target/football-crawler.jar app.jar

# Copy chromedriver (optional, if using selenium)
COPY chromedriver /usr/local/bin/chromedriver

# Expose the app port
EXPOSE 8082

# Run the app
ENTRYPOINT ["java","-jar","app.jar"]
