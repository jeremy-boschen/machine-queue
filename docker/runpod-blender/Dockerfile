# The runpod-render image for blender.render@1 (engines/runpod_engine.py). Built by .github/workflows/runpod-images.yml
# and tagged agent-<first 16 hex of SHA-256 over this file then engines/runpod_backend/agent.py>, so the engine
# finds the image that matches its own code. Built on RunPod's base image, which RunPod keeps on its hosts:
# a pod downloads only the layers below.
FROM runpod/base:1.4.1-ubuntu2404@sha256:88b67089c36fe9fe8e2e37b0655fccd972eb89f8f04613c1f52a989cd5992318

# The driver's OptiX and graphics libraries come in only when the image asks for them.
ENV NVIDIA_DRIVER_CAPABILITIES=all

RUN apt-get update && apt-get install -y --no-install-recommends curl xz-utils ca-certificates \
        libx11-6 libxi6 libxxf86vm1 libxfixes3 libxrender1 libgl1 libxkbcommon0 libsm6 libice6 libegl1 \
        libglib2.0-0 libxext6 libxinerama1 libxrandr2 libxcursor1 \
    && rm -rf /var/lib/apt/lists/*

# Blender, checked against blender.org's published SHA-256 (the same build the Modal renders used).
ARG BL_VER=5.2.0
RUN curl -fsSL https://download.blender.org/release/Blender5.2/blender-${BL_VER}-linux-x64.tar.xz -o /tmp/bl.tar.xz \
    && curl -fsSL https://download.blender.org/release/Blender5.2/blender-${BL_VER}.sha256 -o /tmp/bl.sha256 \
    && cd /tmp && grep "blender-${BL_VER}-linux-x64.tar.xz" bl.sha256 | sed "s/blender-${BL_VER}-linux-x64.tar.xz/bl.tar.xz/" | sha256sum -c - \
    && mkdir -p /opt/blender && tar -xJf /tmp/bl.tar.xz -C /opt/blender --strip-components=1 && rm /tmp/bl.tar.xz /tmp/bl.sha256 \
    && /opt/blender/blender --version | head -1

COPY engines/runpod_backend/agent.py /opt/mq/agent.py
RUN python3 -c "import ast,sys; ast.parse(open('/opt/mq/agent.py').read())"
EXPOSE 8765
CMD ["python3", "-u", "/opt/mq/agent.py"]
