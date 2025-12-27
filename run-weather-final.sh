#!/bin/bash
cd ~/weather-lab/weather-station
java -cp "target/classes:target/dependency/*" com.weather.WeatherStation
