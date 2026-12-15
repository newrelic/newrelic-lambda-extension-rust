# Lambda Runtime Interface Emulator test image: the real extension binary + a fake NR backend.
# Build context is the repo root:  docker build -f rie-tests/Dockerfile -t nr-ext-rie .
# ECR's Docker Hub mirror: no Docker Hub login or rate limit.
FROM public.ecr.aws/docker/library/rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends musl-tools && rm -rf /var/lib/apt/lists/*
WORKDIR /src
# Only what the build needs, so editing the tests does not recompile the extension.
COPY Cargo.toml Cargo.lock ./
COPY src ./src
# musl = static binary, so it runs on the Lambda image's older glibc.
RUN TARGET="$(uname -m)-unknown-linux-musl" \
 && rustup target add "$TARGET" \
 && cargo build --release --target "$TARGET" \
 && cp "target/$TARGET/release/newrelic-lambda-extension" /newrelic-lambda-extension

FROM public.ecr.aws/lambda/python:3.12
COPY --from=build /newrelic-lambda-extension /opt/extensions/newrelic-lambda-extension
COPY rie-tests/handler.py rie-tests/mock_nr.py ${LAMBDA_TASK_ROOT}/

# NEW_RELIC_LICENSE_KEY (a dummy) is passed at `docker run`, not baked into the image.
ENV NEW_RELIC_ACCOUNT_ID=1 \
    NEW_RELIC_APM_LAMBDA_MODE=true \
    NEW_RELIC_APM_BLOCKING_HANDSHAKE=true \
    NEW_RELIC_HOST=http://127.0.0.1:9999 \
    NEW_RELIC_METRIC_ENDPOINT=http://127.0.0.1:9999/metric \
    NEW_RELIC_LOG_ENDPOINT=http://127.0.0.1:9999/log \
    NEW_RELIC_TELEMETRY_ENDPOINT=http://127.0.0.1:9999/telemetry \
    NEW_RELIC_EXTENSION_CIRCUIT_BREAKER_THRESHOLD=3 \
    NEW_RELIC_EXTENSION_CIRCUIT_BREAKER_SKIP_INVOKES=6 \
    NEW_RELIC_EXTENSION_LOG_LEVEL=DEBUG \
    NEW_RELIC_EXTENSION_SEND_FUNCTION_LOGS=true

# The mock runs next to the extension (loopback only); the base image's own entrypoint runs RIE.
ENTRYPOINT ["/bin/sh", "-c", "python3 ${LAMBDA_TASK_ROOT}/mock_nr.py & exec /lambda-entrypoint.sh ${HANDLER:-handler.lambda_handler}"]
