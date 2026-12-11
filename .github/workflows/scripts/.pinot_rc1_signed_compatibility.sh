#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations

set -euo pipefail

old_sha=affe120ac8e858ace266961931f0c4dabfe21704
new_sha=e5a6a4036005ff1d6d1d9484051c9b7e6ed4b1d4
fingerprint=F6C06B50BFB7A502B1F95901FE4489E8BC6B342D
nexus=https://repository.apache.org/content/repositories/orgapachepinot-1087
suite=compatibility-verifier/multi-stage-query-engine-test-suite

test "${OLD_COMMIT:-}" = "$old_sha"
test "${NEW_COMMIT:-}" = "$new_sha"
test "${TEST_SUITE:-}" = "$suite"
test "$(git rev-parse HEAD^)" = "$new_sha"
git diff --quiet "$new_sha" HEAD -- compatibility-verifier pinot-compatibility-verifier

work=$(mktemp -d "$RUNNER_TEMP/pinot-rolling-rc1.XXXXXXXX")
evidence="$GITHUB_WORKSPACE/rolling-recovery-evidence"
mkdir -p "$evidence"
recordLogs() {
  if test -d "$work/run/logs"; then
    find "$work/run/logs" -maxdepth 1 -type f -name '*.log' -exec cp {} "$evidence/" \;
  fi
  for version in old new; do
    product_log="$work/$version/bin/logs/pinot-all.log"
    if test -f "$product_log"; then
      cp "$product_log" "$evidence/$version-pinot-all.log"
    fi
  done
}
trap recordLogs EXIT

fetch() {
  curl --fail --silent --show-error --location --retry 3 --connect-timeout 20 --max-time 450 \
    "$1" --output "$2"
}

verifySignature() {
  local signature=$1 artifact=$2 receipt=$3
  gpgv --status-fd 1 --keyring "$GNUPGHOME/pubring.kbx" "$signature" "$artifact" > "$evidence/$receipt" 2>&1
  grep -F "[GNUPG:] VALIDSIG $fingerprint " "$evidence/$receipt"
}

verifyBinary() {
  local source=$1 name=$2 expected=$3 label=$4
  local archive="$work/$name"
  fetch "$source/$name" "$archive"
  fetch "$source/$name.sha512" "$archive.sha512"
  fetch "$source/$name.asc" "$archive.asc"
  test "$(awk '{print $1; exit}' "$archive.sha512")" = "$expected"
  printf '%s  %s\n' "$expected" "$archive" | sha512sum --check | tee "$evidence/$label-checksum.log"
  verifySignature "$archive.asc" "$archive" "$label-signature.log"
  mkdir -p "$work/$label"
  tar -xzf "$archive" --strip-components=1 -C "$work/$label"
}

export GNUPGHOME="$work/keys"
install -d -m 700 "$GNUPGHOME"
fetch https://dist.apache.org/repos/dist/release/pinot/KEYS "$work/KEYS"
gpg --batch --quiet --import "$work/KEYS" > "$evidence/keys-import.log" 2>&1

verifyBinary https://archive.apache.org/dist/pinot/apache-pinot-1.6.0 apache-pinot-1.6.0-bin.tar.gz \
  b19a4f2153c081ae35317bd21d09eeffe877fe1a76eda9c9e01ecdf2071e2da8a400edc067b50195494bfcf667b8c8c10e1b80bb8bd06f6457d1cb9525105abd old &
old_download=$!
verifyBinary https://dist.apache.org/repos/dist/dev/pinot/apache-pinot-1.6.1-rc1 apache-pinot-1.6.1-bin.tar.gz \
  5d4114d70dfc58ec1126e15e26a89523c1e99653eec5202eecf27b85658f558f2639ce6a2faa063e3e643de5056e5a794d673ee3f622af8dfabf3ea4d499a4d5 new &
new_download=$!

# Recreate the exact classpath from the RC1 release build without compiling a mutable tree.
python3 - "$work" .github/workflows/scripts/pinot-rc1-verifier-runtime.tsv "$nexus" <<'PY'
import concurrent.futures
import hashlib
from pathlib import Path, PurePosixPath
import subprocess
import sys

work, manifest = map(Path, sys.argv[1:3])
nexus = sys.argv[3]
repositories = {"stage": nexus, "central": "https://repo.maven.apache.org/maven2",
                "confluent": "https://packages.confluent.io/maven"}
library = work / "verifier-lib"
library.mkdir()
entries = [line.split("\t") for line in manifest.read_text().splitlines() if not line.startswith("#")]
assert len(entries) == 440
assert len({PurePosixPath(path).name for _, _, path in entries}) == len(entries)

def download(entry):
    expected, repository, path = entry
    artifact = PurePosixPath(path)
    if artifact.is_absolute() or ".." in artifact.parts or artifact.suffix != ".jar":
        raise ValueError(f"Invalid verifier runtime entry: {path}")
    target = library / artifact.name
    subprocess.run(["curl", "--fail", "--silent", "--show-error", "--location", "--retry", "3",
                    "--connect-timeout", "20", "--max-time", "120",
                    f"{repositories[repository]}/{path}", "--output", str(target)], check=True)
    digest = hashlib.sha256()
    with target.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != expected:
        raise ValueError(f"Verifier runtime checksum mismatch: {target.name}")
    return str(target)

with concurrent.futures.ThreadPoolExecutor(max_workers=8) as workers:
    jars = list(workers.map(download, entries))
(work / "verifier-classpath").write_text(":".join(jars))
print(f"Verified all {len(jars)} pinned RC1 verifier runtime JARs")
PY

fetch "$nexus/org/apache/pinot/pinot-compatibility-verifier/1.6.1/pinot-compatibility-verifier-1.6.1.jar.asc" "$work/verifier.asc"
verifySignature "$work/verifier.asc" "$work/verifier-lib/pinot-compatibility-verifier-1.6.1.jar" verifier-signature.log
wait "$old_download"
wait "$new_download"

cat > "$work/ReadReleaseManifest.java" <<'JAVA'
import java.util.jar.JarFile;

class ReadReleaseManifest {
  public static void main(String[] args) throws Exception {
    try (JarFile artifact = new JarFile(args[0])) {
      String version = artifact.getManifest().getMainAttributes().getValue("Implementation-Version");
      System.out.println("Implementation-Version: " + version);
      if (version == null || !version.endsWith("-" + args[1])) {
        throw new IllegalStateException("Expected runtime revision " + args[1]);
      }
    }
  }
}
JAVA
java "$work/ReadReleaseManifest.java" "$work"/old/lib/pinot-all-*-jar-with-dependencies.jar "$old_sha" | tee "$evidence/old-runtime-revision.log"
java "$work/ReadReleaseManifest.java" "$work"/new/lib/pinot-all-*-jar-with-dependencies.jar "$new_sha" | tee "$evidence/new-runtime-revision.log"

kafka_name=kafka_2.13-4.2.1.tgz
kafka_checksum=f643e31266268e920aa98ead9a061026c98dac2886932ad468565ba59bcb7fb4f98a4c4f62727367e1bd87515f3b016e6f6ccccad8b12bdef8b091b0fb577170
fetch "https://archive.apache.org/dist/kafka/4.2.1/$kafka_name" "$work/$kafka_name"
printf '%s  %s\n' "$kafka_checksum" "$work/$kafka_name" | sha512sum --check | tee "$evidence/kafka-checksum.log"
mkdir -p "$work/run/kafka"
tar -xzf "$work/$kafka_name" --strip-components=1 -C "$work/run/kafka"

for version in old new; do
  mkdir -p "$work/run/${version}TargetDir/pinot-tools/target"
  ln -s "$work/$version" "$work/run/${version}TargetDir/pinot-tools/target/pinot-tools-pkg"
done

runner="$work/pinot-compatibility-verifier/target/pinot-compatibility-verifier-pkg/bin"
mkdir -p "$runner" "$work/harness"
ln -s "$work/verifier-lib/pinot-compatibility-verifier-1.6.1.jar" "$runner/../../pinot-compatibility-verifier-1.6.1.jar"
cp compatibility-verifier/{compCheck.sh,utils.inc} "$work/harness/"
export PINOT_VERIFIER_CLASSPATH=$(cat "$work/verifier-classpath")
cat > "$runner/pinot-compat-test-runner.sh" <<'RUNNER'
#!/usr/bin/env bash
set -euo pipefail
exec "$JAVA_HOME/bin/java" -Xms2G -Xmx2G -Dlog4j2.configurationFile=pinot-compatibility-verifier-log4j2.xml \
  -cp "$PINOT_VERIFIER_CLASSPATH" org.apache.pinot.compat.CompatibilityOpsRunner "$@"
RUNNER
chmod 0700 "$runner/pinot-compat-test-runner.sh"

cat > "$work/harness/component-readiness.sh" <<'READINESS'
waitForServerStartup() {
  local role=$1 admin_port=$2 query_port=$3
  local deadline=$((SECONDS + 240))
  local startup_log=""
  while ((SECONDS < deadline)); do
    startup_log=$(ls -t "$LOG_DIR"/"$role".*.log 2>/dev/null | head -1)
    if [[ -n "$startup_log" ]] &&
        grep -Fq 'Started Pinot [SERVER]' "$startup_log" &&
        curl --fail --silent --max-time 2 "http://localhost:$admin_port/health/readiness" >/dev/null &&
        nc -z -w 1 localhost "$query_port" >/dev/null 2>&1; then
      sleep 5
      echo "$role is query-ready"
      return 0
    fi
    sleep 1
  done
  echo "$role failed to reach query readiness within 240 seconds" >&2
  curl --silent --show-error --max-time 2 -w '\nHTTP %{http_code}\n' "http://localhost:$admin_port/health/readiness" >&2 || true
  if [[ -n "$startup_log" ]]; then tail -n 100 "$startup_log" >&2; fi
  return 1
}
waitForBrokerStartup() {
  local deadline=$((SECONDS + 240))
  local startup_log=""
  while ((SECONDS < deadline)); do
    startup_log=$(ls -t "$LOG_DIR"/broker.*.log 2>/dev/null | head -1)
    if [[ -n "$startup_log" ]] &&
        grep -Fq 'Started Pinot [BROKER]' "$startup_log" &&
        curl --fail --silent --max-time 2 "http://localhost:$BROKER_QUERY_PORT/health" >/dev/null; then
      sleep 3
      echo 'Broker is routing-ready'
      return 0
    fi
    sleep 1
  done
  echo 'Broker failed to reach routing readiness within 240 seconds' >&2
  if [[ -n "$startup_log" ]]; then tail -n 100 "$startup_log" >&2; fi
  return 1
}
READINESS

awk '
  /^function waitForBrokerReady\(\) \{/ {
    print "source \"$(dirname \"$0\")/component-readiness.sh\""
    print "function waitForBrokerReady() { waitForBrokerStartup || exit 1; }"
    skip = 1
    replaced++
    next
  }
  /^function waitForServerReady\(\) \{/ {
    print "function waitForServerReady() { waitForServerStartup server \"$SERVER_ADMIN_PORT\" \"$SERVER_NETTY_PORT\" || exit 1; }"
    skip = 1
    replaced++
    next
  }
  /^function waitForServer2Ready\(\) \{/ {
    print "function waitForServer2Ready() { waitForServerStartup server2 \"$SERVER_2_ADMIN_PORT\" \"$SERVER_2_NETTY_PORT\" || exit 1; }"
    skip = 1
    replaced++
    next
  }
  skip { if ($0 == "}") skip = 0; next }
  { print }
  END { if (replaced != 3) exit 1 }
' "$work/harness/compCheck.sh" > "$work/harness/compCheck.ready.sh"
mv "$work/harness/compCheck.ready.sh" "$work/harness/compCheck.sh"
bash -n "$work/harness/compCheck.sh"
diff -u compatibility-verifier/compCheck.sh "$work/harness/compCheck.sh" > "$evidence/readiness-only.diff" || test "$?" = 1

cd "$work"
bash "$work/harness/compCheck.sh" -w "$work/run" -t "$GITHUB_WORKSPACE/$suite" | tee "$evidence/replay.log"
grep -Fxq 'All tests passed' "$evidence/replay.log"
