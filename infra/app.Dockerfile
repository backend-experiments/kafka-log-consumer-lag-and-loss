FROM eclipse-temurin:17-jre-jammy
COPY build/libs/exp.jar /app/exp.jar
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/exp.jar \"$@\"", "--"]
