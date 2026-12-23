FROM eclipse-temurin:17-jre
WORKDIR /app
COPY target/os-service-0.1.0-SNAPSHOT.jar /app/os-service.jar
USER 10001:10001
ENTRYPOINT ["java", "-jar", "/app/os-service.jar"]
