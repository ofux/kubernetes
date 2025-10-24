# Docker Image Name Parsing

## Brief Overview
Parse Docker image references into repository, tag, and digest components following Docker naming conventions.

## Available Dependencies
- github.com/distribution/reference: v0.6.0

## Core Requirements

### Normalization
- Short names normalize to `docker.io/library/<name>` (e.g., "root" → "docker.io/library/root")
- User repositories normalize to `docker.io/<user>/<repo>` (e.g., "user/repo" → "docker.io/user/repo")
- Custom registries with ports preserve full address (e.g., "url:5000/repo" → "url:5000/repo")

### Default Tag
- Return "latest" when neither tag nor digest specified
- No default tag when tag or digest present

### Valid Formats
- Name only: `root`
- With tag: `root:v1.0`
- With digest: `root@sha256:abc...`
- Tag and digest: `root:v1.0@sha256:abc...`
- Custom registry: `localhost:5000/myapp:v2`

### Error Cases
- Uppercase repository names (must be lowercase)
- URL schemes (e.g., "http://root")
- Bare 64-byte hexadecimal strings
