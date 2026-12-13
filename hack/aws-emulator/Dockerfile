FROM public.ecr.aws/amazonlinux/amazonlinux:2023-minimal
# aarch64 (Apple Silicon) 또는 x86_64
ARG TARGETARCH_RPM=aarch64
ADD https://downloads.aws.com/aws-emulator/packages/aws-emulator/LTS/latest/aws-emulator-${TARGETARCH_RPM}.rpm /tmp/aws-emulator.rpm
RUN rpm -i /tmp/aws-emulator.rpm && rm /tmp/aws-emulator.rpm \
    && mkdir -p /home/emulator && chown 1000 /home/emulator
USER 1000
ENV HOME=/home/emulator
ENTRYPOINT ["aws-emulator"]
