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
# the address arrives as the devcache_apt BuildKit secret, which no layer and
# no history entry keeps (a build argument's value is recorded in the
# history). Used when set and reachable, its apt setting removed before the
# layer ends; an absent or empty secret builds the same image from the
# public mirrors. The image has no curl, so bash's /dev/tcp probes it. The
# setting is written in apt's nested form ("Acquire { http { Proxy ...").
RUN --mount=type=secret,id=devcache_apt \
    set -eu; \
    proxy=""; \
    if [ -s /run/secrets/devcache_apt ]; then proxy=$(cat /run/secrets/devcache_apt); fi; \
    if [ -n "$proxy" ]; then \
        hp=${proxy#*://}; hp=${hp%%/*}; hp=${hp##*@}; \
        h=${hp%:*}; p=${hp##*:}; [ "$p" != "$hp" ] || p=80; \
        if timeout 3 bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$h" "$p" 2>/dev/null; then \
            printf 'Acquire { http { Proxy "%s"; }; };\n' "$proxy" > /etc/apt/apt.conf.d/01devcache; \
        fi; \
    fi; \
    apt-get update; \
    apt-get install -y --no-install-recommends iptables coreutils mawk util-linux; \
    rm -rf /var/lib/apt/lists/* /etc/apt/apt.conf.d/01devcache
