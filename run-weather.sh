#!/bin/bash
cd ~/weather-lab/weather-station

# Find all needed JARs
KAFKA_JAR="/home/fares/.m2/repository/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar"
SLF4J_API=$(find ~/.m2/repository -name "slf4j-api*.jar" | head -1)
SLF4J_SIMPLE=$(find ~/.m2/repository -name "slf4j-simple*.jar" | head -1)

java -cp "target/classes:$KAFKA_JAR:$SLF4J_API:$SLF4J_SIMPLE" \
  com.weather.WeatherStation
