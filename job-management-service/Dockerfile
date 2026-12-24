FROM eclipse-temurin:21.0.10_7-jdk-alpine AS build
WORKDIR /build
COPY . .
RUN sh mvnw -B -pl job-management-service -am package -DskipTests

FROM eclipse-temurin:21.0.10_7-jre-alpine
WORKDIR /app
COPY --from=build /build/job-management-service/target/job-management-service-*.jar app.jar
USER 10001
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
