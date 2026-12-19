FROM gradle:9.3.0-jdk21 AS build
WORKDIR /src
COPY . .
RUN gradle --no-daemon :ingestor:installDist :reference-loader:installDist :flink-jobs:shadowJar :api:bootJar

FROM eclipse-temurin:21-jre AS ingestor
WORKDIR /app
COPY --from=build /src/ingestor/build/install/ingestor .
COPY config config
CMD ["bin/ingestor"]

FROM eclipse-temurin:21-jre AS reference-loader
WORKDIR /app
COPY --from=build /src/reference-loader/build/install/reference-loader .
CMD ["bin/reference-loader"]

FROM eclipse-temurin:21-jre AS api
WORKDIR /app
COPY --from=build /src/api/build/libs/api-1.0-SNAPSHOT.jar api.jar
CMD ["java", "-jar", "api.jar"]

FROM flink:2.3.1-java21 AS jobs
COPY --from=build /src/flink-jobs/build/libs/flink-jobs-1.0-SNAPSHOT-all.jar /jobs/flink-jobs.jar
COPY scripts/submit-jobs.sh /submit-jobs.sh
CMD ["bash", "/submit-jobs.sh"]
