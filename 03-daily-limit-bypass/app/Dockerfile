FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
COPY src src
RUN mvn -q package

FROM eclipse-temurin:21-jre
COPY --from=build /build/target/*.jar /app.jar
CMD ["java", "-jar", "/app.jar"]
