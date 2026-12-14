FROM maven:3.9.9-eclipse-temurin-21 AS builder
WORKDIR /build

COPY coordinator/pom.xml .
RUN mvn dependency:go-offline -B

COPY coordinator/src ./src
RUN mvn package -DskipTests -B

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

RUN apk add --no-cache curl

COPY --from=builder /build/target/chronos-coordinator-1.0.0.jar app.jar
COPY dashboard/ /app/dashboard/

EXPOSE 8080

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
