package com.weather;

import org.apache.kafka.clients.producer.*;
import java.util.*;

public class WeatherStation {
    
    public static void main(String[] args) throws Exception {
        System.out.println("=== Starting Weather Station ===");
        
        // Kafka configuration
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        
        Random rand = new Random();
        long stationId = 1;
        long messageNumber = 1;
        int sentCount = 0;
        
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            while (true) {
                // Generate weather data
                int humidity = 30 + rand.nextInt(70);
                int temperature = 50 + rand.nextInt(80);
                int windSpeed = 1 + rand.nextInt(30);
                
                // Generate battery status
                String batteryStatus;
                double batteryRand = rand.nextDouble();
                if (batteryRand < 0.30) batteryStatus = "low";
                else if (batteryRand < 0.70) batteryStatus = "medium";
                else batteryStatus = "high";
                
                // Create JSON
                long timestamp = System.currentTimeMillis() / 1000;
                String message = String.format(
                    "{\"station_id\":%d,\"s_no\":%d,\"battery_status\":\"%s\"," +
                    "\"status_timestamp\":%d,\"weather\":{\"humidity\":%d," +
                    "\"temperature\":%d,\"wind_speed\":%d}}",
                    stationId, messageNumber, batteryStatus, timestamp,
                    humidity, temperature, windSpeed
                );
                
                // Randomly drop 10% of messages
                if (rand.nextDouble() < 0.10) {
                    System.out.println("[DROPPED] Message #" + messageNumber);
                } else {
                    // Send without callback (simpler)
                    ProducerRecord<String, String> record = 
                        new ProducerRecord<>("weather-data", message);
                    producer.send(record);
                    
                    sentCount++;
                    System.out.println("[SENT #" + sentCount + "] Station " + stationId + 
                                     " | Seq: " + messageNumber + 
                                     " | Battery: " + batteryStatus + 
                                     " | Humidity: " + humidity + "%");
                }
                
                Thread.sleep(1000);
                messageNumber++;
            }
        }
    }
}
