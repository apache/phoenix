<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Developer tools

This directory holds developer and operational tooling that sits alongside the Maven build:
pre-commit checks, release preparation scripts, code coverage, IDE configuration, and the cluster
and performance test harness. Nothing in `dev/` is packaged into release artifacts, and no Java
sources live here because no Maven module compiles files under this directory.

## Test and performance harness

* `harness/` - Cluster and performance test harness. `px-cluster` manages a multi-role Phoenix
  cluster, `px-suite` and `px-run` execute test suites and individual runs, and the measurement
  scripts collect runtime telemetry. Every command talks to the cluster through a single substrate
  contract so test suites run unchanged across backends (Docker Compose today, and Kubernetes once
  its backend is added). Only the backend calls the container runtime directly. See
  `harness/README.md` for an overview and `harness/docs/backends.md` for the substrate contract and
  rendered deployment directory layout.
* `code-coverage/run-coverage.sh` - Runs the Maven build with the `coverage` profile, aggregates
  the JaCoCo report, and optionally uploads results to SonarQube. See `code-coverage/README.md`.

## Pre-commit checking

* `test-patch.sh` - Runs pre-commit checks on a candidate patch using the settings in
  `test-patch.properties` (such as the 100-column line length limit and zero release-audit
  warnings).
* `smart-apply-patch.sh` - Fetches and applies a patch from a JIRA attachment, URL, or stdin.
* `phoenix-personality.sh` - Apache Yetus personality for Phoenix defining the active plug-ins,
  module list, and build flags.
* `jenkins_precommit_jira_yetus.sh`, `jenkins_precommit_github_yetus.sh` - CI entry points into
  Apache Yetus for JIRA patch attachments and GitHub pull requests.
* `jenkinsEnv.sh` - Exports toolchain paths needed by Jenkins build agents.
* `docker/Dockerfile.yetus`, `docker/Dockerfile.multibranch` - Container image definitions for
  pre-commit and multibranch Jenkins jobs.
* `gather_machine_environment.sh` - Records installed tool versions and host details on a build
  machine so failure logs capture the build environment.
* `rebuild_hbase.sh` - Rebuilds HBase locally against the Hadoop 3 profile when Phoenix requires a
  local HBase snapshot.
* `cache-apache-project-artifact.sh` - Downloads and caches an upstream Apache artifact for reuse
  across builds.

## Release preparation

* `create-release/` - Automated release pipeline. `do-release-docker.sh` drives the workflow inside
  a container, while `do-release.sh`, `release-build.sh`, and `release-util.sh` implement tagging
  and publishing. See `create-release/README.txt`.
* `make_rc.sh` - Builds a release candidate from a local working tree.
* `phoenix-vote.sh` - Verifies a release candidate by checking checksums and signatures, running
  the release audit, building from source, and running unit tests.
* `release_files/LICENSE`, `release_files/NOTICE` - License and notice files bundled into binary
  distributions.
* `misc_utils/git_jira_fix_version_check.py` - Checks git commit history against JIRA fix versions
  for a release. See `misc_utils/README.md`.

## Code style and IDE settings

* `PhoenixCodeTemplate.xml` - Eclipse code formatter profile used by `spotless:apply`.
* `phoenix.importorder` - Import ordering enforced by the formatter.
* `eclipse_prefs_phoenix.epf` - Baseline Eclipse workspace preferences for Phoenix development.
