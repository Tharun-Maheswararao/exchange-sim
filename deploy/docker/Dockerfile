# Generic image for the Java services. Build context is the repository root; run
# `./gradlew installDist` first so build/install/<service> exists.
FROM eclipse-temurin:21-jre
ARG SERVICE
ENV SERVICE=${SERVICE}
COPY ${SERVICE}/build/install/${SERVICE} /app
ENTRYPOINT ["sh", "-c", "exec /app/bin/$SERVICE"]
