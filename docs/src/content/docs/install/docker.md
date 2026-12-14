---
title: Docker
description: Run Vykar with Docker Compose, verify a local backup and schedule daily backups.
---

The `ghcr.io/borgbase/vykar` image runs on Linux AMD64 and ARM64 and includes a read-only web interface for monitoring backups. This example uses Docker Compose and local folders so you can test a backup without a storage account.

<a class="install-screenshot" href="/images/daemon-status-page.webp">
  <img src="/images/daemon-status-page.webp" width="2198" height="1512" alt="Vykar daemon read-only status page" />
</a>

## Set up Docker Compose

In a new working directory, create three folders and a test file.

```sh
mkdir documents repo restored
echo "My first backup" > documents/test.txt
```

Save the following as `vykar.yaml`. The paths are inside the container. The schedule takes effect when you start the daemon.

```yaml
repositories:
  - url: /repo
sources:
  - /data/documents
schedule:
  enabled: true
  every: "24h"
```

Save this as `compose.yaml` in the same directory.

```yaml
services:
  vykar:
    image: ghcr.io/borgbase/vykar:latest
    command: ["daemon", "--http-listen", "0.0.0.0:7575", "--http-allow-public"]
    ports:
      - "127.0.0.1:7575:7575"
    hostname: my-server
    restart: unless-stopped
    environment:
      - VYKAR_PASSPHRASE
    volumes:
      - ./vykar.yaml:/etc/vykar/config.yaml:ro
      - ./documents:/data/documents:ro
      - ./repo:/repo
      - ./restored:/restored
      - vykar-cache:/cache
volumes:
  vykar-cache:
```

The source and config are read-only. Vykar needs write access to the repository, restore folder and cache. Keep the hostname stable so snapshots identify the same machine across container restarts.

## Run your first backup

Set `VYKAR_PASSPHRASE` in the shell you'll use for the remaining commands. Replace the example value and keep a separate copy of your passphrase.

```sh
export VYKAR_PASSPHRASE='your-test-passphrase'
```

Initialize the new repository once, back up the source and check that the snapshot contains `test.txt`.

```sh
docker compose run --rm vykar init
docker compose run --rm vykar backup
docker compose run --rm vykar list
docker compose run --rm vykar snapshot list latest
```

## Restore a test file

```sh
docker compose run --rm vykar restore latest /restored/check
```

Open the copy of `test.txt` under `restored/check` on the host. It should contain “My first backup”.

## Schedule daily backups

[Back up the repository key](/init-setup#back-up-your-repository-key). To back up your own files, replace `./documents` with the host folder you want to protect. Keep the container path in sync with `vykar.yaml`. For [remote storage](/backends), change the repository URL and initialize the new repository before starting the daemon.

```sh
docker compose up -d
docker compose logs vykar
```

Open `http://127.0.0.1:7575` on the Docker host to see recent snapshots and the next scheduled backup. The daemon listens on all interfaces inside the container, but Docker publishes the port only on the host’s loopback interface.

Supply the same passphrase whenever you recreate the container. For unattended deployments, you can mount a Docker secret and set `encryption.passcommand` to `"cat /run/secrets/vykar_passphrase"` instead of passing the environment variable.

See [Schedule Backups](/daemon#docker) to reload the config or trigger a backup.

## Run without Compose

With the same files and exported passphrase, start the daemon and its read-only web interface. The image entrypoint is `vykar`, so the command starts with `daemon`.

```sh
docker run -d --name vykar-daemon --hostname my-server \
  -p 127.0.0.1:7575:7575 \
  -e VYKAR_PASSPHRASE \
  -v "$PWD/vykar.yaml:/etc/vykar/config.yaml:ro" \
  -v "$PWD/documents:/data/documents:ro" \
  -v "$PWD/repo:/repo" \
  -v "$PWD/restored:/restored" \
  -v vykar-cache:/cache \
  ghcr.io/borgbase/vykar daemon --http-listen 0.0.0.0:7575 --http-allow-public
```

For a new repository, initialize it first. Replace `-d --name vykar-daemon` with `--rm`, omit `-p 127.0.0.1:7575:7575` and replace everything after the image name with `init`. Repeat with `backup`, then start the daemon as shown above.

Run `docker exec vykar-daemon vykar list` to inspect snapshots while it runs.

## Image variants

The `apprise` variant (`ghcr.io/borgbase/vykar:latest-apprise`) includes the Apprise CLI for sending notifications to 100+ services from hooks. See [Notifications with Apprise](/recipes#apprise-multi-service).

The image includes `curl`, `jq`, and `bash` for use in [hooks](/configuration#hooks) (e.g. monitoring webhooks, JSON payloads). To add other tools, extend the image.

```dockerfile
FROM ghcr.io/borgbase/vykar
RUN apk add --no-cache sqlite
```
