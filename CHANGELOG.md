# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History
### v2.13.1
- :arrow_up: Update `@tak-ps/node-cot` to 14.69.0 (from 14.63.0). It is a peer dependency of `@tak-ps/etl`, which now resolves it to the latest release
- :arrow_up: Update Node.js 24 to 26: Docker base image `public.ecr.aws/lambda/nodejs:26` and `node-version` 26 in the GitHub workflows, as in `etl-aprs`. `engines` stays `>= 24`
- :arrow_up: Update dependencies: `@tak-ps/etl` 11.6.0, `eslint` 10.17.0, `tsx` 4.23.18, `typescript-eslint` 8.79.0, and raise the ranges in `package.json` to match. `npm audit` reports 0 vulnerabilities. `typescript` stays on 6.0.3, as `typescript-eslint` requires below 6.1.0
- :pencil2: Update the licence notice in the README
### v2.13.0
- :bug: Submit features with the `default` Output schema, so CloudTAK styles them with the layer's Field Mappings instead of the legacy Styles. Without a `schema`, `@tak-ps/etl` posts to the legacy `/layer/<id>/cot` endpoint, which only applies the layer's Styles and ignores its Mappings. The task publishes a single unnamed Output schema, which `@tak-ps/etl` exposes as `default`
- :tada: Add `idSuffix` to each feature's `metadata`: the `-N` / `-gc-N` suffix this task adds to the id of each part of a split Multi* or GeometryCollection feature (empty otherwise), read the way the legacy Styles read it. A Field Mapping `id` template only sees metadata, so without it the parts of one source feature would all get the same id and overwrite each other. Use `prefix-{{uniq}}{{idSuffix}}` instead of `prefix-{{uniq}}`. It is listed in the Output schema
- :rocket: **Action required:** a layer that styled this ETL with the legacy Styles needs equivalent Mappings (schema `default`, destination `CoreFeature`) before it upgrades, including a default Mapping with a null query. Legacy `delete` queries have no Mapping equivalent. Features without a matching Mapping are still delivered as CoT, but unstyled
- :white_check_mark: Test that features are posted to `/api/connection/<id>/submit` with the schema and the id suffixes, and that the task publishes the schema (`test/schema.test.ts`)
- :arrow_up: Update dependencies: `@tak-ps/etl` 11.4.1, `eslint` 10.16.0, `typescript-eslint` 8.75.0, and raise the ranges in `package.json` to match. `npm audit` reports 0 vulnerabilities, so the `npm audit --production` CI step passes. `typescript` stays on 6.0.3, as `typescript-eslint` requires below 6.1.0

### v2.12.1
- :arrow_up: Update `@tak-ps/etl` to `^11.4.0`. CloudTAK v14 requires ETLs to be on ETL-Base v11 or higher. v11 publishes Output schemas as named schemas, so this task needed no change for that, and the release also works with CloudTAK v13
- :arrow_up: Update the other dependencies within their existing ranges, which clears the `npm audit --production` findings that the deploy workflow checks
### v2.12.0

- :rocket: Add Capabilities document
- :arrow_up: Update GH Actions
- :arrow_up: Update GitHub Actions to releases that run on Node.js 24, clearing the Node.js 20 deprecation warnings: `actions/checkout` v7, `actions/setup-node` v7, `aws-actions/configure-aws-credentials` v6 and `docker/setup-buildx-action` v4 and `docker/setup-buildx-action` v4. `aws-actions/amazon-ecr-login` v2 already runs on Node.js 24. Not yet run in CI on these versions
- :rocket: Pin the workflow runners to `ubuntu-24.04` instead of `ubuntu-latest`, so the `ubuntu-latest` migration to Ubuntu 26 (starting October 19, 2026) does not change the build environment unannounced

### v2.11.0

- :arrow_up: Update Core Dependencies

### v2.10.0

- :arrow_up: Update Core Dependencies

### v2.9.0

- :arrow_up: Update Core Dependencies

### v2.8.0

- :arrow_up: Update Core Dependencies

### v2.7.0

- :arrow_up: Update Core Dependencies

### v2.6.0

- :arrow_up: Update Core Dependencies

### v2.5.0

- :arrow_up: Update Core Deps

### v2.4.0

- :arrow_up: Update Core Deps

### v2.3.0

- :arrow_up: Update Core Deps

### v2.2.0

- :tada: Handle MultiGeometries

### v2.1.0

- :tada: Add Invalid Geometry Filtering

### v2.0.0

- :tada: Update to `CloudTAK@v6`

### v1.4.0

- :tada: Add Capabilities API

### v1.3.0

- :rocket: Add ability to remove ID

### v1.2.0

- :rocket: Add Fallback ID

### v1.1.0

- :rocket: Make Query Params and Headers Optional

### v1.0.1

- :bug: Fix Build error

### v1.0.0

- :tada: Initial Commit
