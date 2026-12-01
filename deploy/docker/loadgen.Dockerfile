# The in-cluster load generator and chaos agent image (deploy/helm/exsim-tools): the
# replayer, the verifier, the C++ feed handler, kubectl, helm and the harness scripts.
# Build context is the repository root; run `./gradlew installDist` first.
#
#   docker build -f deploy/docker/loadgen.Dockerfile -t exsim/loadgen:dev .

FROM ubuntu:24.04 AS feed-handler
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make git ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY integration/feed-handler /src
RUN cmake -S /src -B /build && cmake --build /build -j 4 && /build/test_feed

FROM eclipse-temurin:21-jre
ARG KUBECTL_VERSION=v1.34.1
ARG HELM_VERSION=v3.19.0
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates python3 iptables procps gzip \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl" -o /usr/local/bin/kubectl \
    && chmod +x /usr/local/bin/kubectl \
    && curl -fsSL "https://get.helm.sh/helm-${HELM_VERSION}-linux-${TARGETARCH}.tar.gz" \
       | tar -xz -C /usr/local/bin --strip-components=1 "linux-${TARGETARCH}/helm"
WORKDIR /opt/exsim
COPY replayer/build/install/replayer replayer/build/install/replayer
COPY verifier/build/install/verifier verifier/build/install/verifier
COPY --from=feed-handler /build/exsim_subscriber build/feed-handler/exsim_subscriber
COPY deploy/k8s deploy/k8s
COPY deploy/helm deploy/helm
COPY chaos chaos
COPY bench bench
