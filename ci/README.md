# CI Workflow

## Sqlsmith

Sqlsmith has two `cron` workflows.
1. Frontend tests
2. E2e tests

It is separate from PR workflow because:
1. Fuzzing tests might fail as new features and generators are added.
2. Avoid slowing down PR workflow, fuzzing tests take a while to run.
   We can include failing tests in e2e / unit tests when encountered.

## CI build image

Bump `BUILD_ENV_VERSION=vYYYYMMDD` in `ci/.env` when changing
`ci/Dockerfile` or `ci/rust-toolchain`. Use a fresh tag for each revision
of these inputs. The PR pipeline checks ECR Public anonymously. An existing
tag needs no AWS access. Registry errors fail the check without publishing.

For a missing tag the pipeline waits for `rw-ci-image-publisher`, which
checks the exact PR revision and maintainer approval independently. Use a
same-repository PR targeting main. If review is still pending, get approval
on the latest commit and retry the failed check. A maintainer can carry a
fork change on a reviewed branch. Never add registry credentials to PR jobs.

Run `ci/test-build-ci-image.sh` to test the check offline.
