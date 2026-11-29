#!/usr/bin/env bash
# Usage, from the generated Android project: resolve-android-gradle-dependencies.sh <gradle arguments...>
#
# Runs ./gradlew with --dry-run, which downloads the wrapper, the plugins and what configuring the task graph needs without running the app's tasks. Runs it again, a bounded number of times, only when the failure report shows that a download failed; any other failure exits on the first attempt with Gradle's status.
set -euo pipefail

attempts=4
delay=30

# A plugin lookup that a repository fails with a 429 or 5xx is reported only as the plugin not being found, so that message counts as a failed download too.
download_failure='was not found in any of the following sources|Received status code (408|429|5[0-9]{2}) from server|Server returned HTTP response code: (408|429|5[0-9]{2}) |Downloading from [^ ]+ failed: timeout|is disabled due to earlier error|java\.net\.(ConnectException|SocketException|SocketTimeoutException|UnknownHostException)|(Read|Connect|Connection) timed out|Connection reset|Remote host terminated the handshake|Temporary failure in name resolution|failed to respond'
compile_failure='compilation (error|failed)'

log="$(mktemp)"
trap 'rm -f "$log"' EXIT

for ((attempt = 1; ; attempt++)); do
  status=0
  ./gradlew "$@" --dry-run 2>&1 | tee "$log" || status=$?
  if ((status == 0)); then
    exit 0
  fi
  # Gradle's failure report, or the wrapper's stack trace when Gradle never started: earlier warnings do not decide a retry.
  report="$(sed -nE '/^(FAILURE:|Exception in thread "main")/,$p' "$log")"
  if grep -qiE "$compile_failure" <<<"$report" || ! grep -qE "$download_failure" <<<"$report"; then
    echo "::error::Gradle failed for a reason other than a download, so it is not retried."
    exit "$status"
  fi
  if ((attempt == attempts)); then
    echo "::error::Gradle could not download its dependencies in $attempts attempts."
    exit "$status"
  fi
  echo "::warning::A Gradle download failed (attempt $attempt of $attempts); trying again in ${delay}s."
  sleep "$delay"
  delay=$((delay * 2))
done
