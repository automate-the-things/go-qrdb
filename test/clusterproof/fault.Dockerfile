# Copyright 2026 Jeremy Hahn
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The cluster proof's fault image: iptables, coreutils, mawk and util-linux for the default nemesis commands.
FROM debian:bookworm-slim

# Optional apt cache (#2061), as in build/docker/devcontainer/Dockerfile:
# used when set and reachable, removed before the layer ends. The image has
# no curl, so bash's /dev/tcp probes it.
ARG DEVCACHE_APT_PROXY=""
RUN set -eu; \
    if [ -n "$DEVCACHE_APT_PROXY" ]; then \
        hp=${DEVCACHE_APT_PROXY#*://}; hp=${hp%%/*}; hp=${hp##*@}; \
        h=${hp%:*}; p=${hp##*:}; [ "$p" != "$hp" ] || p=80; \
        if timeout 3 bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$h" "$p" 2>/dev/null; then \
            echo "Acquire::http::Proxy \"$DEVCACHE_APT_PROXY\";" > /etc/apt/apt.conf.d/01devcache; \
        fi; \
    fi; \
    apt-get update; \
    apt-get install -y --no-install-recommends iptables coreutils mawk util-linux; \
    rm -rf /var/lib/apt/lists/* /etc/apt/apt.conf.d/01devcache
