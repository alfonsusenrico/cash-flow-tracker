# Spec Delta: release-pipeline

## MODIFIED Requirements

### Requirement: Scoped Image Cleanup
Release cleanup SHALL remove dangling images this project built, labelled `cash-flow-tracker.managed=true` or with this deployment's Compose project name, and this project's release-tagged images whose release is no longer retained. It SHALL NOT remove unlabelled images, other projects' images, images of a retained release, or images with any other tag. A failed cleanup SHALL be reported as a warning without failing the promoted release.

#### Scenario: Shared host
- **GIVEN** dangling images with this project's label, with this Compose project's label, with no label, and with another project's label, plus a tagged image with this project's label
- **WHEN** release cleanup runs
- **THEN** only the two dangling images of this project SHALL be removed

#### Scenario: Expired release
- **GIVEN** release images of four releases, of which three are retained, and another project's image tagged with the expired commit
- **WHEN** release cleanup runs
- **THEN** only this project's images of the expired release SHALL be removed

## ADDED Requirements

### Requirement: Release Images Carry the Commit
A production deploy SHALL build the API, frontend and backup images with the release commit as their tag, and SHALL run exactly those images. The tag SHALL be recorded in the release's own runtime environment, so later Compose commands for that release use the same images. A build outside a deploy SHALL use the tag `local`.

#### Scenario: Two deploys
- **WHEN** a second commit is deployed
- **THEN** the first commit's images SHALL still exist under their own tag, unchanged

#### Scenario: Local build
- **WHEN** a developer builds without setting a tag
- **THEN** the images SHALL be tagged `local`, and release cleanup SHALL never remove them

### Requirement: Verified Release Rollback
One script SHALL return the running code to a retained release. It SHALL verify the release directory and its tagged images, start the application containers without building, wait until they, the web port and the API's database connection work, and only then move `current`. Otherwise it SHALL exit with the reason and leave `current` unchanged. It SHALL NOT run or reverse migrations, and SHALL say so.

#### Scenario: Roll back to a retained release
- **WHEN** the owner rolls back to a release whose directory and images exist
- **THEN** that commit's API, frontend, web and backup containers SHALL run, and `current` SHALL point to it
- **AND** the database and Redis containers SHALL NOT be recreated

#### Scenario: Release without its images
- **WHEN** the target release is missing, is incomplete, was deployed before images were tagged, or lacks one of its images
- **THEN** the script SHALL refuse before starting anything, and the running containers SHALL be unchanged

#### Scenario: Target does not become healthy
- **WHEN** the target's containers do not become healthy in time, or its API cannot read the database
- **THEN** the script SHALL fail, `current` SHALL be unchanged, and the message SHALL say how to return to the release `current` names

### Requirement: Loopback Web Port
The Compose stack SHALL publish the web port on `127.0.0.1` unless `WEB_BIND_ADDRESS` names another address. Production SHALL use the default.

#### Scenario: Default configuration
- **WHEN** the stack starts without `WEB_BIND_ADDRESS`
- **THEN** the web port SHALL accept connections on `127.0.0.1` only
