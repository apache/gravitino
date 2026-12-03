---
title: "Publish Docker Images"
slug: "/publish-docker-images"
keyword: "docker"
license: "This software is licensed under the Apache License version 2."
---


## Introduction

The Apache Gravitino project provides a set of Docker images to facilitate the publishing, development, and testing of the Gravitino project.
[Apache Docker Hub](https://hub.docker.com/u/apache) repository publishes the official Gravitino Docker images.

## Publish Docker Images to Docker Hub

Use GitHub actions to publish Docker images to the Docker Hub repository.

Any committer with write access to the repository can run the publish workflows, from any branch
or tag, and they sign in to Docker Hub with the account ASF Infra provides. Official release images
are published by the release manager as part of the release process.

1. Open the [Docker publish link](https://github.com/apache/gravitino/actions/workflows/docker-image.yml)
2. Click the `Run workflow` button.
3. Select the branch you want to build
   + Selecting the main branch results in publishing the Docker image with the specified tag and the latest tag.
   + Selecting another branch, results are publishing the Docker image with the specified tag.
   + To build a release tag, keep the workflow on `main` and enter the tag (for example `v1.2.0-rc5`) in
     `Git tag or branch to build`. The workflow from `main` then builds the code at that tag.
4. Choose the image you want to build
   + `apache/gravitino-ci:hive`.
   + `apache/gravitino-ci:trino`.
   + Future plans include support for other data sources.
5. Input the `tag name`, for example: `0.1.0`, Then build and push the Docker image name. The Docker image name is in the format:
   1. `apache/gravitino-ci:{image-type}-0.1.0` if this is a trino CI image, image-type is `trino`, `hive`, `kerberos-hive`, `doris`, `ranger`.
   2. `apache/gravitino-playground:{image-type}-0.1.0` if this is a playground image, image-type is `trino`, `hive`, `ranger`.
   3. `apache/gravitino:0.1.0` if this is a gravitino server image.
   4. `apache/gravitino-iceberg-rest:0.1.0` if this is an iceberg-rest server image.
6. The workflow signs in to Docker Hub with the `DOCKERHUB_USER` and `DOCKERHUB_TOKEN` secrets provided by ASF Infra, so no Docker username or token is needed.
7. If you want to update the latest tag, select the box for `Whether to update the latest tag`.
8. Wait for the workflow to complete. A new Docker image appears in the [Apache Docker Hub](https://hub.docker.com/u/apache) repository.

## More Details of Docker Images

+ [Gravitino Docker images](docker-image-details.md)
