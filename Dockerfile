# ECJ 3.4x (runtime JSP compiler) is built for Java 21, so build and run on 21.
FROM maven:3.9-eclipse-temurin-21 AS builder

WORKDIR /build
COPY ./src ./src
COPY ./WebContent ./WebContent
COPY ./pom.xml ./pom.xml

RUN mvn -B -ntp clean package

FROM eclipse-temurin:21-jre

WORKDIR /opt
COPY --from=builder /build/WebContent ./WebContent
COPY ./pyx.properties ./hibernate.cfg.xml ./log4j.properties ./pyx.sqlite ./

RUN useradd user
USER user

COPY --from=builder /build/target/PYX-jar-with-dependencies.jar ./app.jar

ENTRYPOINT ["java", "-jar", "/opt/app.jar"]
