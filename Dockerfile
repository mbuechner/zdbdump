FROM docker.io/library/maven:3-amazoncorretto-25@sha256:0c2af2466c5316da4fc2998554fbe4fc0b026f442b8fd32f00446f38fba3579d AS build
ARG SOURCE_DATE_EPOCH
WORKDIR /build
COPY pom.xml ./
COPY src ./src
# Use the release commit timestamp when the workflow supplies it.
RUN mvn -B -ntp ${SOURCE_DATE_EPOCH:+"-Dproject.build.outputTimestamp=$SOURCE_DATE_EPOCH"} clean verify

FROM docker.io/library/amazoncorretto:27@sha256:96d55dc4c9c80c9c5760837c210dc01fa572441694054b921b8c8f414c3bfb9d
LABEL maintainer="Michael Büchner <m.buechner@dnb.de>"
# Drop this workaround once the Corretto base includes the fixed AL2023 expat.
RUN if rpm -q expat-2.8.3-1.amzn2023.0.1; then \
      dnf -y --releasever=2023.12.20261215 upgrade expat-2.11.0-1.amzn2023.0.1 && dnf clean all; \
    fi
ENV TZ=Europe/Berlin
ENV HOME=/home/zdbdump
ENV ZDBDUMP_PORT=8080
ENV XDG_CONFIG_HOME=/tmp
WORKDIR /home/zdbdump
RUN mkdir -p data/tmp && chown -R 10001:0 data && chmod -R g=u data
COPY --from=build /build/target/zdbdump.jar ./
COPY --from=build /build/target/classes/META-INF/sbom/application.cdx.json ./zdbdump-sbom.json
# Tomcat and MVStore must start with a read-only root and an arbitrary OpenShift UID.
VOLUME ["/tmp", "/home/zdbdump/data"]
USER 10001:10001
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=40s --retries=3 CMD curl --fail --silent --show-error --noproxy '*' --output /dev/null "http://127.0.0.1:${ZDBDUMP_PORT}${ZDBDUMP_PATH_PREFIX%/}/actuator/health"
CMD ["java", "-Xms256m", "-Xmx512m", "-jar", "zdbdump.jar"]
