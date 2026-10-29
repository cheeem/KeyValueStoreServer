# To compile and link the key value store server:
# docker build -t kvss .
# To run the key value store server:
# docker run --rm -p 8080:8080 --security-opt seccomp=seccomp.json kvss

FROM alpine:3.24 AS build
RUN apk add --no-cache build-base linux-headers liburing-dev
WORKDIR /app
COPY src/ ./src
RUN gcc -O2 -Wall -Wextra src/*.c -luring -o server

FROM alpine:3.24
RUN apk add --no-cache liburing python3
WORKDIR /app
COPY --from=build /app/server .
EXPOSE 8080
ENTRYPOINT ["./server"]
